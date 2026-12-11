import contextlib
from typing import Collection
import asyncio
import datetime
import logging

from hat import aio
from hat.drivers import net
from hat.drivers import tls
from hat.drivers.tls import fg3
from hat.drivers.tls import fg4
from hat.drivers.tls import fg6
from hat.drivers.tls import fg7
from hat.drivers.tls import fg254
from hat.drivers.tls.tg import fg3 as fg3_tg
from hat.drivers.tls.tg import fg4_v1 as fg4_tg
from hat.drivers.tls.tg import fg7 as fg7_tg
from hat.drivers.tls.tg import fg10 as fg10_tg
import hat.event.common

from hat.gateway import common


mlog: logging.Logger = logging.getLogger(__name__)


async def create(conf: common.DeviceConf,
                 eventer_client: hat.event.eventer.Client,
                 event_type_prefix: common.EventTypePrefix
                 ) -> 'TlsMasterDevice':
    event_types = [(*event_type_prefix, 'system', 'remote_device',
                    str(i['address']), 'enable')
                   for i in conf['remote_devices']]
    params = hat.event.common.QueryLatestParams(event_types)
    result = await eventer_client.query(params)

    device = TlsMasterDevice(conf=conf,
                             eventer_client=eventer_client,
                             event_type_prefix=event_type_prefix)

    try:
        for event in result.events:
            await device.process_event(event)

    except BaseException:
        await aio.uncancellable(device.async_close())
        raise

    return device


class TlsMasterDevice(common.Device):

    def __init__(self,
                 conf: common.DeviceConf,
                 eventer_client: hat.event.eventer.Client,
                 event_type_prefix: common.EventTypePrefix):
        self._async_group = aio.Group()
        self._conf = conf
        self._eventer_client = eventer_client
        self._event_type_prefix = event_type_prefix
        self._conns = {}
        self._link = None
        self._endpoint = None
        self._remote_groups = {}
        self._remote_enabled = {i['address']: False
                                for i in conf['remote_devices']}
        self._remote_status = {i['address']: None
                               for i in conf['remote_devices']}
        self._status = None
        self._remote_confs = {i['address']: i for i in conf['remote_devices']}
        self._next_job_number = 1
        self._job_mappings = {i: None for i in range(1, 256)}
        self._log = _create_logger_adapter(conf['name'])

        self._async_group.spawn(self._link_loop)

    @property
    def async_group(self) -> aio.Group:
        return self._async_group

    async def process_event(self, event: hat.event.common.Event):
        try:
            suffix = event.type[len(self._event_type_prefix):]
            address = int(suffix[2])

            if suffix[0] == 'system':
                await self._process_system_event(address, event)

            else:
                raise Exception('unsupported event type')

        except Exception as e:
            self._log.warning('error processing event %s: %s',
                              event.type, e, exc_info=e)

    async def _link_loop(self):

        async def cleanup():
            with contextlib.suppress(ConnectionError):
                await self._set_status('DISCONNECTED')

            if self._endpoint:
                self._endpoint.close()

        async def on_connect(link: tls.Link):
            try:
                await self._set_status('CONNECTING')
                self._link = tls.MasterLink(link)

                await self._set_status('CONNECTED')

                for address, enabled in self._remote_enabled.items():
                    if enabled:
                        self._enable_remote(address)

                await self._link.wait_closed()

            finally:
                self._log.debug('closing link master loop')
                await aio.uncancellable(cleanup())

        try:
            while True:
                try:
                    await self._set_status('CONNECTING')
                    self._endpoint = await tls.create_net_client_endpoint(
                            on_connect,
                            net.TcpAddress(self._conf['host'],
                                           self._conf['port']),
                            self._conf['reconnect_delay'])

                    await self._endpoint.wait_closed()
                except Exception as e:
                    self._log.warning('net client endpoint failed to '
                                      'create: %s', e, exc_info=e)
                    await self._set_status('DISCONNECTED')
                    await asyncio.sleep(self._conf['reconnect_delay'])
                    continue

        except Exception as e:
            self._log.error('create link master error: %s', e, exc_info=e)

        finally:
            self._log.debug('closing link master loop')
            self.close()
            self._conns = {}
            await aio.uncancellable(cleanup())

    async def _connection_loop(self, group, address):

        async def cleanup():
            with contextlib.suppress(ConnectionError):
                await self._set_remote_status('DISCONNECTED', address)

            conn = self._conns.pop(address, None)
            if conn:
                await conn.async_close()

        try:
            while True:
                await self._set_remote_status('CONNECTING', address)

                try:
                    self._conns[address] = await self._link.open_connection(
                            addr=address)

                except Exception as e:
                    self._log.warning('link master (link) failed to '
                                      'create: %s', e, exc_info=e)
                    await self._set_remote_status('DISCONNECTED', address)
                    await asyncio.sleep(self._conf['reconnect_delay'])
                    continue

                await self._set_remote_status('CONNECTED', address)
                group.spawn(self._receive_loop, address)

                await self._conns[address].wait_closed()
                await self._set_remote_status('DISCONNECTED', address)
                self._conns.pop(address)

        except Exception as e:
            self._log.error('connection loop error: %s', e, exc_info=e)

        finally:
            self._log.debug('closing remote device %s', address)
            group.close()
            await aio.uncancellable(cleanup())

    async def _receive_loop(self, address):
        try:
            while True:
                data, test = await self._conns[address].receive()

                if test:
                    self._log.debug('test msg: %s', data)
                    continue

                res = tls.decode_general_msg(
                        tls.decode_packet(data).data)

                for msg in res.msgs:
                    await self._process_slave_message(msg, address)
        except ConnectionError as e:
            self._log.error('receive loop error: %s', e, exc_info=e)
            await self._set_remote_status('DISCONNECTED', address)
            await self._conns[address].async_close()

    async def _process_system_event(self, address, event):
        if event.type[-3] == 'command':
            await self._process_command(address, event)

        elif event.type[-1] == 'enable':
            self._process_enable(address, event)

        else:
            raise Exception('unsupported system event type')

    async def _process_slave_message(self,
                                     msg: tls.ResMsg | None,
                                     address: int) -> None:
        if msg is None:
            return

        session_id = self._job_mappings.get(msg.job_number, None)
        if msg.function_group == 3:
            await self._process_fg3(msg.dts, session_id, address)

        elif msg.function_group == 4:
            await self._process_fg4(msg.dts, session_id, address)

        elif msg.function_group == 6:
            await self._process_fg6(msg.dts, session_id, address)

        elif msg.function_group == 7:
            await self._process_fg7(msg.dts, session_id, address)

        elif msg.function_group == 10:
            await self._process_fg10(msg.dts, session_id, address)

        elif msg.function_group == 254:
            await self._process_fg254(msg.dts, session_id, address)

        else:
            await self._process_other(msg, session_id, address)

    async def _process_fg3(self,
                           dts: Collection[tls.DT],
                           session_id: int,
                           address: int) -> None:
        timestamp = None

        for dt in dts:
            data_type = fg3.DataType.ERROR
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_error(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'ioc_error': data.ioc_error,
                               'cm_error': data.cm_error,
                               'projection_error': data.projection_error,
                               'passive': data.passive},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.ADDITIONAL_ERROR
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_error(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'error': data.error,
                               'manufacturer_error': data.manufacturer_error},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.TIME_STAMP
            if dt.type == data_type.value:
                timestamp = fg3.decode(data_type, dt.data)
                continue

            data_type = fg3.DataType.OPERATING_PARAMETERS
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'acquisition_period_length': data.acquisition_period_length, # NOQA
                              'transmission_procedure': data.transmission_procedure.name}, # NOQA
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.AIR_TEMPERATURE
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.RELATIVE_AIR_HUMIDITY
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.WIND_DIRECTION
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.WIND_SPEED_AVERAGE
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.BRIGHTNESS
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.WIND_SPEED_PEAK
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3.DataType.MELTING_POINT_TEMPERATURE
            if dt.type == data_type.value:
                data = fg3.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg3_tg.DataType.WIND_DIRECTION_PEAK
            if dt.type == data_type.value:
                data = fg3_tg.decode(data_type, dt.data)
                await self._register_data(
                        fg=3,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            self._log.debug('Got unsupported dt on fg3')
            await self._register_data(
                    fg=3,
                    dt_type='OTHER',
                    dt=dt.channel,
                    data=dt.data.hex(),
                    session_id=session_id,
                    time=None,
                    address=address)

    async def _process_fg4(self,
                           dts: Collection[tls.DT],
                           session_id: int,
                           address: int) -> None:
        timestamp = None

        for dt in dts:
            data_type = fg4.DataType.ERROR
            if dt.type == data_type.value:
                data = fg4.decode(data_type, dt.data)
                await self._register_error(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'ioc_error': data.ioc_error,
                               'cm_error': data.cm_error,
                               'projection_error': data.projection_error,
                               'passive': data.passive},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4.DataType.NON_DISPLAYABLE_VMS
            if dt.type == data_type.value:
                data = fg4.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'codes': data.codes},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4.DataType.DEFECTIVE_LAMPS
            if dt.type == data_type.value:
                data = fg4.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'defective_main_lamps': data.defective_main_lamps, # NOQA
                              'defective_additional_lamps': data.defective_additional_lamps}, # NOQA
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4.DataType.ADDITIONAL_ERROR
            if dt.type == data_type.value:
                data = fg4.decode(data_type, dt.data)
                await self._register_error(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'error': data.error,
                               'manufacturer_error': data.manufacturer_error},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4.DataType.OPERATING_MODE
            if dt.type == data_type.value:
                data = fg4.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'mode': data.mode},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4.DataType.TIME_STAMP
            if dt.type == data_type.value:
                timestamp = fg4.decode(data_type, dt.data)
                continue

            data_type = fg4.DataType.TIME_STAMP_WITH_SEQUENCE_NUMBER
            if dt.type == data_type.value:
                timestamp = fg4.decode(
                        fg4.DataType.TIME_STAMP_WITH_SEQUENCE_NUMBER,
                        dt.data)
                continue

            data_type = fg4.DataType.BRIGHTNESS
            if dt.type == data_type.value:
                data = fg4.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'value': data.value,
                              'automatic': data.automatic,
                              'messages': data.messages},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4.DataType.SETTING_STATUS
            if dt.type == data_type.value:
                data = fg4.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'display_principle': data.display_principle.name,
                              'setting_code': data.setting_code,
                              'function': {
                                  'type': data.function.type.name,
                                  'status_error': data.function.status_error,
                                  'status_not_terminated': data.function.status_not_terminated, # NOQA
                                  'indication_time': data.function.indication_time}, # NOQA
                              'component_statuses': data.component_statuses},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4_tg.DataType.CONTROLLER_STATUS_V1
            if dt.type == data_type.value:
                data = fg4_tg.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'controller': data.controller,
                              'comm_error': data.comm_error,
                              'conf_error': data.conf_error,
                              'drivers': data.drivers},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            if dt.type == 194:
                self._log.debug(f'Got dt of type 194: {dt}')
                continue

            data_type = fg4_tg.DataType.PICTURE_SEQUENCE
            if dt.type == data_type.value:
                data = fg4_tg.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'intensity': data.intensity,
                              'on': data.on,
                              'sequence': [{'picture': i.picture,
                                            'duration': i.duration}
                                           for i in data.sequence]},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4_tg.DataType.LUXMETER_INTENSITY
            if dt.type == data_type.value:
                data = fg4_tg.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'intensities': data.intensities},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg4_tg.DataType.CONFIGURATION_VERSION
            if dt.type == data_type.value:
                data = fg4_tg.decode(data_type, dt.data)
                await self._register_data(
                        fg=4,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'date': data.date,
                              'name': data.name},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            self._log.debug('Got unsupported dt on fg4')
            await self._register_data(
                    fg=4,
                    dt_type='OTHER',
                    dt=dt.channel,
                    data=dt.data.hex(),
                    session_id=session_id,
                    time=None,
                    address=address)

    async def _process_fg6(self,
                           dts: Collection[tls.DT],
                           session_id: int,
                           address: int) -> None:
        timestamp = None

        for dt in dts:
            data_type = fg6.DataType.ERROR
            if dt.type == data_type.value:
                data = fg6.decode(data_type, dt.data)
                await self._register_error(
                        fg=6,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'ioc_error': data.ioc_error,
                               'cm_error': data.cm_error,
                               'projection_error': data.projection_error,
                               'passive': data.passive},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg6.DataType.ADDITIONAL_ERROR
            if dt.type == data_type.value:
                data = fg6.decode(data_type, dt.data)
                await self._register_error(
                        fg=6,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'error': data.error,
                               'manufacturer_error': data.manufacturer_error},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg6.DataType.NEGATIVE_ACKNOWLEDGMENT
            if dt.type == data_type.value:
                data = fg6.decode(data_type, dt.data)
                await self._register_data(
                        fg=6,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'manufacturer_code': data.manufacturer_code,
                              'cause': data.cause},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg6.DataType.TIME_STAMP
            if dt.type == 30:
                timestamp = fg6.decode(data_type, dt.data)
                continue

            data_type = fg6.DataType.OPERATING_PARAMETERS
            if dt.type == data_type.value:
                data = fg6.decode(data_type, dt.data)
                await self._register_data(
                        fg=6,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'acquisition_period_length': data.acquisition_period_length, # NOQA
                              'transmission_procedure': data.transmission_procedure.name}, # NOQA
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg6.DataType.DOOR_CONTACT
            if dt.type == data_type.value:
                data = fg6.decode(data_type, dt.data)
                await self._register_data(
                        fg=6,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'open': data.open},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            if dt.type == 255:
                self._log.debug(f'Got dt of type 255: {dt}')
                continue

            self._log.debug('Got unsupported dt on fg6')
            await self._register_data(
                    fg=6,
                    dt_type='OTHER',
                    dt=dt.channel,
                    data=dt.data.hex(),
                    session_id=session_id,
                    time=None,
                    address=address)

    async def _process_fg7(self,
                           dts: Collection[tls.DT],
                           session_id: int,
                           address: int) -> None:
        timestamp = None

        for dt in dts:
            data_type = fg7.DataType.ERROR
            if dt.type == 1:
                data = fg7.decode(data_type, dt.data)
                await self._register_error(
                        fg=7,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'ioc_error': data.ioc_error,
                               'cm_error': data.cm_error,
                               'projection_error': data.projection_error,
                               'passive': data.passive},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg7.DataType.ADDITIONAL_ERROR
            if dt.type == data_type.value:
                data = fg7.decode(data_type, dt.data)
                await self._register_error(
                        fg=7,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'error': data.error,
                               'manufacturer_error': data.manufacturer_error},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg7.DataType.TIME_STAMP
            if dt.type == 30:
                timestamp = fg7.decode(data_type, dt.data)
                continue

            data_type = fg7_tg.DataType.STATUS_REPORT
            if dt.type == data_type.value:
                data = fg7_tg.decode(data_type, dt.data)
                await self._register_data(
                        fg=7,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'state': data.state,
                              'manufacturer_code': data.manufacturer_code},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            self._log.debug('Got unsupported dt on fg7')
            await self._register_data(
                    fg=7,
                    dt_type='OTHER',
                    dt=dt.channel,
                    data=dt.data.hex(),
                    session_id=session_id,
                    time=None,
                    address=address)

    async def _process_fg10(self,
                            dts: Collection[tls.DT],
                            session_id: int,
                            address: int) -> None:
        timestamp = None

        for dt in dts:
            data_type = fg10_tg.DataType.ERROR
            if dt.type == data_type.value:
                data = fg10_tg.decode(data_type, dt.data)
                await self._register_error(
                        fg=10,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'ioc_error': data.ioc_error,
                               'cm_error': data.cm_error,
                               'projection_error': data.projection_error,
                               'passive': data.passive},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            self._log.debug('Got unsupported dt on fg10')
            await self._register_data(
                    fg=10,
                    dt_type='OTHER',
                    dt=dt.channel,
                    data=dt.data.hex(),
                    session_id=session_id,
                    time=None,
                    address=address)

    async def _process_fg254(self,
                             dts: Collection[tls.DT],
                             session_id: int,
                             address: int) -> None:
        timestamp = None

        for dt in dts:
            data_type = fg254.DataType.ERROR
            if dt.type == data_type.value:
                data = fg254.decode(data_type, dt.data)
                await self._register_error(
                        fg=254,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        error={'manufacturer_code': data.manufacturer_code,
                               'ioc_error': data.ioc_error,
                               'cm_error': data.cm_error,
                               'projection_error': data.projection_error,
                               'passive': data.passive},
                        session_id=session_id,
                        time=timestamp,
                        address=address)
                continue

            data_type = fg254.DataType.TIME_SYNCHRONISATION
            if dt.type == data_type.value:
                data = fg254.decode(data_type, dt.data)
                await self._register_data(
                        fg=254,
                        dt_type=data_type.name,
                        dt=dt.channel,
                        data={'summer_time': data.summer_time,
                              'hour': data.hour,
                              'minute': data.minute,
                              'second': data.second,
                              'month': data.month,
                              'year': data.year,
                              'day_of_week': data.day_of_week},
                        session_id=session_id,
                        time=None,
                        address=address)
                continue

            data_type = fg254.DataType.STATIC_DEVICE_CHARACTERISTICS
            if dt.type == data_type.value:
                data = fg254.decode(data_type, dt.data)
                await self._register_data(
                    fg=254,
                    dt_type=data_type.name,
                    dt=dt.channel,
                    data={'manufacturer_code': data.manufacturer_code,
                          'device_identification': data.device_identification.hex()}, # NOQA
                    session_id=session_id,
                    time=None,
                    address=address)
                continue

            self._log.debug('Got unsupported dt on fg254')
            await self._register_data(
                fg=254,
                dt_type='OTHER',
                dt=dt.channel,
                data=dt.data.hex(),
                session_id=session_id,
                time=None,
                address=address)

    async def _process_other(self, msg, session_id, address):

        for dt in msg.dts:
            self._log.debug('received message for unknown FG:\n'
                            f'FG: {msg.function_group}\n'
                            f'DT: {dt.type}\n'
                            f'channel: {dt.channel}\n'
                            f'data: {dt.data}\n')
            await self._register_data(
                    fg=msg.function_group,
                    dt_type='OTHER',
                    dt=dt.channel,
                    data=dt.data.hex(),
                    session_id=session_id,
                    time=None,
                    address=address)

    def _process_enable(self, address, event) -> None:
        enable = event.payload.data
        if not isinstance(enable, bool):
            raise Exception('invalid enable event payload')

        if address not in self._remote_enabled:
            self._log.warning('received enable for unexpected '
                              'remote device')
            return

        self._remote_enabled[address] = enable

        if not enable:
            self._disable_remote(address)

        elif not self._link:
            return

        else:
            self._enable_remote(address)

    async def _process_command(self, address, event) -> None:
        command = event.payload.data['command']
        fg = int(event.type[-2])
        dt = int(event.type[-1])
        session_id = event.payload.data['session_id']
        data_type = event.payload.data['type']
        conn = self._conns[address]
        command_msg = None

        if data_type == 'TIME_SYNCHRONISATION':
            identifier = tls.ReqIdentifier.STATUS_MESSAGE
            data = fg254.TimeSynchronisationData(
                        summer_time=command['summer_time'],
                        hour=command['hour'],
                        minute=command['minute'],
                        second=command['second'],
                        day=command['day'],
                        month=command['month'],
                        year=command['year'],
                        day_of_week=command['day_of_week'])
            if fg == 254:
                dt = tls.DT(
                    channel=dt,
                    type=fg254.DataType.TIME_SYNCHRONISATION.value,
                    data=fg254.encode(data))

            else:
                raise ValueError('unsupported FG for the given command')

        elif data_type == 'STATIC_DEVICE_CHARACTERISTICS':
            identifier = tls.ReqIdentifier.RETRIEVAL_PARAMETER
            if fg == 254:
                dt = tls.DT(
                    channel=dt,
                    type=fg254.DataType.STATIC_DEVICE_CHARACTERISTICS.value,
                    data=b'')

            else:
                raise ValueError('unsupported FG for the given command')

        elif data_type == 'OPERATING_PARAMETERS':
            identifier = tls.ReqIdentifier.PARAMETER_ASSIGNMENT
            if fg == 3:
                data = fg3.OperatingParametersData(
                            acquisition_period_length=command['acquisition_period_length'], # NOQA
                            transmission_procedure=fg3.TransmissionProcedure[command['transmission_procedure']]) # NOQA
                dt = tls.DT(
                    channel=dt,
                    type=fg3.DataType.OPERATING_PARAMETERS.value,
                    data=fg3.encode(data))

            elif fg == 6:
                data = fg6.OperatingParametersData(
                        acquisition_period_length=command[
                            'acquisition_period_length'],
                        transmission_procedure=fg6.TransmissionProcedure[command['transmission_procedure']]) # NOQA
                dt = tls.DT(
                    channel=dt,
                    type=fg6.DataType.OPERATING_PARAMETERS.value,
                    data=fg6.encode(data))

            elif fg == 10:
                data = fg10_tg.OperatingParametersData(
                        local_automatics_enabled=command[
                            'local_automatics_enabled'],
                        local_automatics_parameters=command[
                            'local_automatics_parameters'])
                dt = tls.DT(
                    channel=dt,
                    type=fg10_tg.DataType.OPERATING_PARAMETERS.value,
                    data=fg10_tg.encode(data))

            else:
                raise ValueError('unsupported FG for the given command')

        elif data_type == 'SETTING_STATUS':
            identifier = tls.ReqIdentifier.COMMAND
            if fg == 4:
                function = command['function']
                data = fg4.SettingStatusData(
                        display_principle=fg4.DisplayPrinciple[
                            command['display_principle']],
                        setting_code=command['setting_code'],
                        function=fg4.Function(
                            type=fg4.FunctionType[function['type']],
                            status_error=function['status_error'],
                            status_not_terminated=function[
                                'status_not_terminated'],
                            indication_time=function['indication_time']),
                        component_statuses=command['component_statuses'])
                dt = tls.DT(
                    channel=dt,
                    type=fg4.DataType.SETTING_STATUS.value,
                    data=fg4.encode(data))

            else:
                raise ValueError('unsupported FG for the given command')

        else:
            raise ValueError('unsupported command')

        command_msg = tls.ReqMsg(
                function_group=fg,
                identifier=identifier,
                job_number=self._get_job_number(session_id),
                dts=[dt])
        general_msg = tls.GeneralMsg(node=address,
                                     msgs=[command_msg])
        await conn.send(self._encode_message(general_msg))

    async def _register_data(self, fg, dt_type, dt, data, session_id, time,
                             address):
        event = hat.event.common.RegisterEvent(
                type=(*self._event_type_prefix, 'gateway', 'remote_device',
                      f'{address}', 'data', f'{fg}', f'{dt}'),
                source_timestamp=_time_to_source_timestamp(time),
                payload=hat.event.common.EventPayloadJson(
                    {'type': dt_type,
                     **({'session_id': session_id} if session_id else {}),
                     'data': data}))

        await self._eventer_client.register([event])

    async def _register_error(self, fg, dt_type, dt, error, session_id, time,
                              address):
        event = hat.event.common.RegisterEvent(
                type=(*self._event_type_prefix, 'gateway', 'remote_device',
                      f'{address}', 'error', f'{fg}', f'{dt}'),
                source_timestamp=_time_to_source_timestamp(time),
                payload=hat.event.common.EventPayloadJson(
                    {'type': dt_type,
                     **({'session_id': session_id} if session_id else {}),
                     'error': error}))

        await self._eventer_client.register([event])

    async def _set_status(self, status):
        if self._status == status:
            return

        await self._register_status(status)

        self._status = status

    async def _set_remote_status(self, status, address):
        if self._remote_status[address] == status:
            return

        await self._register_remote_status(status, address)

        self._remote_status[address] = status

    async def _register_status(self, status):
        event = hat.event.common.RegisterEvent(
                type=(*self._event_type_prefix, 'gateway', 'status'),
                source_timestamp=None,
                payload=hat.event.common.EventPayloadJson(status))

        await self._eventer_client.register([event])

    async def _register_remote_status(self, status, address):
        event = hat.event.common.RegisterEvent(
                type=(*self._event_type_prefix, 'gateway', 'remote_device',
                      f'{address}', 'status'),
                source_timestamp=None,
                payload=hat.event.common.EventPayloadJson(status))

        await self._eventer_client.register([event])

    def _enable_remote(self, address):
        remote_group = self._remote_groups.get(address)
        if remote_group and remote_group.is_open:
            return

        remote_group = self._async_group.create_subgroup()
        self._remote_groups[address] = remote_group
        remote_group.spawn(self._connection_loop, remote_group, address)

    def _disable_remote(self, address):
        if address in self._remote_groups:
            remote_group = self._remote_groups.pop(address)
            remote_group.close()

    def _get_job_number(self, new_session_id) -> int:
        next_job_number = None

        if self._next_job_number > 255:
            self._next_job_number = 2
            next_job_number = 1
        else:
            next_job_number = self._next_job_number
            self._next_job_number += 1

        self._job_mappings[next_job_number] = new_session_id

        return next_job_number

    def _encode_message(self, message):
        packet = tls.Packet(priority=tls.Priority.CLASS_1,
                            pointer=0,
                            addresses=[(self._conf['address'], message.node)],
                            data=tls.encode_general_msg(message))
        return tls.encode_packet(packet)


info: common.DeviceInfo = common.DeviceInfo(
        type="tls_master",
        create=create,
        json_schema_id="hat-gateway://tls.yaml#/$defs/master",
        json_schema_repo=common.json_schema_repo)


def _time_to_source_timestamp(
        time: fg254.TimeStampData | fg4.TimeStampWithSequenceNumberData | None
        ) -> hat.event.common.Timestamp | None:
    if time:
        date = datetime.date.today()
        dt = datetime.datetime(year=date.year,
                               month=date.month,
                               day=date.day,
                               hour=time.hour,
                               minute=time.minute,
                               second=time.second)
        return hat.event.common.timestamp_from_datetime(dt)

    return None


def _create_logger_adapter(name):
    extra = {'meta': {'type': 'TLSMasterDevice',
                      'name': name}}

    return logging.LoggerAdapter(mlog, extra)
