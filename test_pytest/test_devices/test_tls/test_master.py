import asyncio
import itertools
import math

import pytest

from hat import aio
from hat import json
from hat import util
from hat.drivers import net
from hat.drivers import tls
from hat.drivers.tls import fg3
from hat.drivers.tls import fg4
from hat.drivers.tls import fg6
from hat.drivers.tls import fg254
import hat.event.common

from hat.gateway.devices.tls.master import info


device_name = 'device_name'
event_type_prefix = ('gateway', info.type, device_name)

next_event_ids = (hat.event.common.EventId(1, 1, instance)
                  for instance in itertools.count(1))


class EventerClient(aio.Resource):

    def __init__(self, event_cb=None, query_cb=None):
        self._event_cb = event_cb
        self._query_cb = query_cb
        self._async_group = aio.Group()

    @property
    def async_group(self):
        return self._async_group

    @property
    def status(self):
        raise NotImplementedError()

    async def register(self, events, with_response=False):
        if self._event_cb:
            for event in events:
                await aio.call(self._event_cb, event)

        if not with_response:
            return

        timestamp = hat.event.common.now()
        return [hat.event.common.Event(id=next(next_event_ids),
                                       type=event.type,
                                       timestamp=timestamp,
                                       source_timestamp=event.source_timestamp,
                                       payload=event.payload)
                for event in events]

    async def query(self, params):
        if not self._query_cb:
            return hat.event.common.QueryResult([], False)

        return await aio.call(self._query_cb, params)


@pytest.fixture
def port():
    return util.get_unused_tcp_port()


def get_conf(port,
             address = 201,
             remote_addresses=[],
             response_timeout=0.1,
             status_delay=1,
             reconnect_delay=0.01):

    return {
        'name': '',
        'host': '127.0.0.1',
        'port': port,
        'address': address,
        'reconnect_delay': reconnect_delay,
        'remote_devices': [{'address': address,
                            'response_timeout': response_timeout,
                            'status_delay': status_delay,
                            'reconnect_delay': reconnect_delay}
                           for address in remote_addresses]}


async def create_slave(conf, device_addresses=[], link_cb=None, conn_cb=None):

    async def on_link(link):
        if link_cb:
            await aio.call(link_cb, link)

        slave_link = tls.SlaveLink(link)

        for addr in device_addresses:
            slave_link.async_group.spawn(open_connection, slave_link, addr)

    async def open_connection(slave_link, addr):
        conn = await slave_link.open_connection(addr=addr,
                                                keep_alive_timeout=10)
        if conn_cb:
            await aio.call(conn_cb, conn)

    return await tls.create_net_server_endpoint(
        link_cb=on_link,
        addr=net.TcpAddress(conf['host'], conf['port']))


async def wait_remote_device_connected_event(event_queue, address):
    event_type = (*event_type_prefix, 'gateway', 'remote_device',
                  str(address), 'status')

    while True:
        event = await event_queue.get()
        if event.type == event_type and event.payload.data == 'CONNECTED':
            break


def encode_res_msg(function_group, identifier, dts, job_number=0, node=0):
    msg = tls.ResMsg(function_group=function_group,
                     identifier=identifier,
                     job_number=job_number,
                     dts=dts)
    general_msg = tls.GeneralMsg(node=node,
                                 msgs=[msg])
    packet = tls.Packet(priority=tls.Priority.CLASS_1,
                        pointer=0,
                        addresses=[],
                        data=tls.encode_general_msg(general_msg))
    return tls.encode_packet(packet)


def decode_req_msg(data_bytes):
    packet = tls.decode_packet(data_bytes)
    general_msg = tls.decode_general_msg(packet.data)
    assert len(general_msg.msgs) == 1
    return general_msg.msgs[0]


def assert_status_event(event, status, address=None):
    if address is None:
        assert event.type == (*event_type_prefix, 'gateway', 'status')
    else:
        assert event.type == (*event_type_prefix, 'gateway', 'remote_device',
                              str(address), 'status')
    assert event.source_timestamp is None
    assert event.payload.data == status


def assert_data_event(event, address, function_group, dt_channel, data_type,
                      data):
    assert event.type == (*event_type_prefix, 'gateway', 'remote_device',
                          str(address), 'data', str(function_group),
                          str(dt_channel))
    assert event.source_timestamp is None
    assert event.payload.data['type'] == data_type

    if isinstance(data, float):
        assert math.isclose(event.payload.data['data'], data, rel_tol=1e-3)
    else:
        assert event.payload.data['data'] == data

    assert 'session_id' not in event.payload.data


def assert_error_event(event, address, function_group, dt_channel,
                       error_type, error):
    assert event.type == (*event_type_prefix, 'gateway', 'remote_device',
                          str(address), 'error', str(function_group),
                          str(dt_channel))
    assert event.source_timestamp is None

    assert event.payload.data['type'] == error_type
    assert event.payload.data['error'] == error
    assert 'session_id' not in event.payload.data


def create_event(event_type, payload_data):
    return hat.event.common.Event(
        id=next(next_event_ids),
        type=event_type,
        timestamp=hat.event.common.now(),
        source_timestamp=None,
        payload=hat.event.common.EventPayloadJson(payload_data))


def create_enable_event(address, enable):
    return create_event((*event_type_prefix, 'system', 'remote_device',
                         str(address), 'enable'),
                        enable)


def create_command_event(address, function_group, dt_channel, session_id,
                         command_type, command):
    payload = {'session_id': session_id,
               'type': command_type,
               'command': command}

    return create_event((*event_type_prefix, 'system', 'remote_device',
                         str(address), 'command', str(function_group),
                         str(dt_channel)),
                        payload)


async def create_device(conf, eventer_client):
    return await aio.call(info.create, conf, eventer_client, event_type_prefix)


def test_device_type():
    assert info.type == 'tls_master'


def test_valid_conf(port):
    conf = get_conf(port, remote_addresses=[1, 2, 3])
    validator = json.DefaultSchemaValidator(info.json_schema_repo)
    validator.validate(info.json_schema_id, conf)


async def test_create(port):
    conf = get_conf(port)
    eventer_client = EventerClient()

    device = await create_device(conf, eventer_client)

    assert device.is_open

    device.close()

    assert not device.is_open
    await device.wait_closing()
    assert device.is_closing
    await device.wait_closed()
    assert device.is_closed

    await eventer_client.async_close()


@pytest.mark.parametrize('remote_addresses', [[], [1], [1, 2, 3]])
async def test_query(port, remote_addresses):
    query_params_queue = aio.Queue()

    conf = get_conf(port, remote_addresses=remote_addresses)

    def on_query(params):
        query_params_queue.put_nowait(params)
        return hat.event.common.QueryResult([], False)

    eventer_client = EventerClient(query_cb=on_query)
    device = await create_device(conf, eventer_client)

    # todo: should it query if no remote devices?
    params = await query_params_queue.get()
    assert isinstance(params, hat.event.common.QueryLatestParams)
    assert set(params.event_types) == {
        (*event_type_prefix, 'system', 'remote_device', str(address),
         'enable')
        for address in remote_addresses}

    await device.async_close()
    await eventer_client.async_close()


async def test_status_no_slave(port):
    event_queue = aio.Queue()

    conf = get_conf(port)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait)
    device = await create_device(conf, eventer_client)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING')

    # device doesn't register DISCONNECTED/CONNECTING on failed connect attempt
    with pytest.raises(asyncio.TimeoutError):
        await aio.wait_for(event_queue.get(), 0.05)

    await device.async_close()

    event = await event_queue.get()
    assert_status_event(event, 'DISCONNECTED')

    await eventer_client.async_close()


async def test_status_connected(port):
    event_queue = aio.Queue()

    conf = get_conf(port)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait)
    slave = await create_slave(conf)
    device = await create_device(conf, eventer_client)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING')

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTED')

    await slave.async_close()

    event = await event_queue.get()
    assert_status_event(event, 'DISCONNECTED')

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING')

    await device.async_close()
    await eventer_client.async_close()


async def test_reconnect(port):
    event_queue = aio.Queue()

    conf = get_conf(port)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait)
    slave = await create_slave(conf)
    device = await create_device(conf, eventer_client)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING')

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTED')

    await slave.async_close()

    event = await event_queue.get()
    assert_status_event(event, 'DISCONNECTED')

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING')

    slave = await create_slave(conf)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTED')

    await device.async_close()
    await slave.async_close()
    await eventer_client.async_close()


async def test_remote_device_status(port):
    event_queue = aio.Queue()
    address = 1

    conf = get_conf(port, remote_addresses=[address])

    # remote device enabled by queried event
    def on_query(params):
        events = [create_enable_event(address, True)]
        return hat.event.common.QueryResult(events, False)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait,
                                   query_cb=on_query)
    slave = await create_slave(conf, [address])
    device = await create_device(conf, eventer_client)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING')

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTED')

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING', address)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTED', address)

    await slave.async_close()

    # todo: not necessarily in this order: first remote device, than device?
    event = await event_queue.get()
    assert_status_event(event, 'DISCONNECTED', address)

    event = await event_queue.get()
    assert_status_event(event, 'DISCONNECTED')

    await device.async_close()
    await eventer_client.async_close()


async def test_enable_remote_device(port):
    event_queue = aio.Queue()
    conn_queue = aio.Queue()
    address = 1

    conf = get_conf(port, remote_addresses=[address])

    eventer_client = EventerClient(event_cb=event_queue.put_nowait)
    slave = await create_slave(conf, [address], conn_cb=conn_queue.put_nowait)
    device = await create_device(conf, eventer_client)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING')

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTED')

    # remote device is disabled by default if no queried events
    with pytest.raises(asyncio.TimeoutError):
        await aio.wait_for(conn_queue.get(), 0.05)

    assert event_queue.empty()

    await aio.call(device.process_event, create_enable_event(address, True))

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTING', address)

    event = await event_queue.get()
    assert_status_event(event, 'CONNECTED', address)

    conn = await conn_queue.get()
    assert conn.is_open
    assert conn.info.addr == address

    await aio.call(device.process_event, create_enable_event(address, False))

    event = await event_queue.get()
    assert_status_event(event, 'DISCONNECTED', address)

    assert event_queue.empty()

    await device.async_close()
    await slave.async_close()
    await eventer_client.async_close()


@pytest.mark.parametrize("remotes_count", [1, 2, 10])
async def test_multiple_remote_devices(port, remotes_count):
    conn_queue = aio.Queue()

    conf = get_conf(port, remote_addresses=range(remotes_count))

    def on_query(params):
        events = [create_enable_event(i, True)
                  for i in range(remotes_count)]
        return hat.event.common.QueryResult(events, False)

    eventer_client = EventerClient(query_cb=on_query)
    slave = await create_slave(conf, range(remotes_count),
                               conn_cb=conn_queue.put_nowait)
    device = await create_device(conf, eventer_client)

    addresses = set()
    for _ in range(remotes_count):
        conn = await conn_queue.get()
        assert conn.is_open
        addresses.add(conn.info.addr)

    assert addresses == set(range(remotes_count))
    assert conn_queue.empty()

    await device.async_close()
    await slave.async_close()
    await eventer_client.async_close()


@pytest.mark.parametrize(
    ('function_group, encoder, dt_type, dt_data, '
     'event_data_type, event_data'), [
        (3,
         fg3.encode,
         fg3.DataType.AIR_TEMPERATURE,
         fg3.AirTemperatureData(value=21.5),
         'AIR_TEMPERATURE',
         {'value': 21.5}),
        (3,
         fg3.encode,
         fg3.DataType.AIR_TEMPERATURE,
         fg3.AirTemperatureData(value=-12.3),
         'AIR_TEMPERATURE',
         {'value': -12.3}),
        (3,
         fg3.encode,
         fg3.DataType.RELATIVE_AIR_HUMIDITY,
         fg3.RelativeAirHumidityData(value=45),
         'RELATIVE_AIR_HUMIDITY',
         {'value': 45}),
        (3,
         fg3.encode,
         fg3.DataType.WIND_DIRECTION,
         fg3.WindDirectionData(value=270),
         'WIND_DIRECTION',
         {'value': 270}),
        (3,
         fg3.encode,
         fg3.DataType.WIND_SPEED_AVERAGE,
         fg3.WindSpeedAverageData(value=3.4),
         'WIND_SPEED_AVERAGE',
         {'value': 3.4}),
        (3,
         fg3.encode,
         fg3.DataType.BRIGHTNESS,
         fg3.BrightnessData(value=1000),
         'BRIGHTNESS',
         {'value': 1000}),
        (3,
         fg3.encode,
         fg3.DataType.OPERATING_PARAMETERS,
         fg3.OperatingParametersData(
             acquisition_period_length=60,
             transmission_procedure=fg3.TransmissionProcedure.REQUEST),
         'OPERATING_PARAMETERS',
         {'acquisition_period_length': 60,
          'transmission_procedure': 'REQUEST'}),
        (4,
         fg4.encode,
         fg4.DataType.SETTING_STATUS,
         fg4.SettingStatusData(display_principle=fg4.DisplayPrinciple.C,
                               setting_code=1,
                               function=fg4.Function(
                                   type=fg4.FunctionType.OFF,
                                   status_error=True,
                                   status_not_terminated=True,
                                   indication_time=1),
                               component_statuses=[1, 2]),
         'SETTING_STATUS',
         {'display_principle': 'C',
          'setting_code': 1,
          'function': {'type': 'OFF',
                       'status_error': True,
                       'status_not_terminated': True,
                       'indication_time': 1},
          'component_statuses': [1, 2]}),
        (6,
         fg6.encode,
         fg6.DataType.OPERATING_PARAMETERS,
         fg6.OperatingParametersData(
             acquisition_period_length=60,
             transmission_procedure=fg6.TransmissionProcedure.ON_CHANGE),
         'OPERATING_PARAMETERS',
         {'acquisition_period_length': 60,
          'transmission_procedure': 'ON_CHANGE'}),
         (254,
          fg254.encode,
          fg254.DataType.STATIC_DEVICE_CHARACTERISTICS,
          fg254.StaticDeviceCharacteristicsData(
              manufacturer_code=42,
              device_identification=b'SomeSign2026'),
          'STATIC_DEVICE_CHARACTERISTICS',
          {'manufacturer_code': 42,
           'device_identification': '536f6d655369676e32303236'}),
    ])
async def test_data(port, encoder, function_group, dt_type, dt_data,
                    event_data_type, event_data):
    address = 1
    dt_channel = 5

    event_queue = aio.Queue()
    conn_queue = aio.Queue()

    conf = get_conf(port, remote_addresses=[address])

    def on_query(params):
        events = [create_enable_event(address, True)]
        return hat.event.common.QueryResult(events, False)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait,
                                   query_cb=on_query)
    slave = await create_slave(conf, [address], conn_cb=conn_queue.put_nowait)
    device = await create_device(conf, eventer_client)

    await wait_remote_device_connected_event(event_queue, address)

    conn = await conn_queue.get()

    dt = tls.DT(channel=dt_channel,
                type=dt_type.value,
                data=encoder(dt_data))
    await conn.send(encode_res_msg(function_group=function_group,
                                   identifier=tls.ResIdentifier.RESULT_MESSAGE,
                                   dts=[dt]))

    event = await event_queue.get()
    assert_data_event(event, address, function_group, dt_channel,
                      event_data_type, event_data)

    assert event_queue.empty()

    await device.async_close()
    await slave.async_close()
    await eventer_client.async_close()


async def test_data_multiple_dts(port):
    address = 1
    function_group = 3

    event_queue = aio.Queue()
    conn_queue = aio.Queue()

    conf = get_conf(port, remote_addresses=[address])

    def on_query(params):
        events = [create_enable_event(address, True)]
        return hat.event.common.QueryResult(events, False)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait,
                                   query_cb=on_query)
    slave = await create_slave(conf, [address], conn_cb=conn_queue.put_nowait)
    device = await create_device(conf, eventer_client)

    await wait_remote_device_connected_event(event_queue, address)

    conn = await conn_queue.get()

    dts = [tls.DT(channel=1,
                  type=fg3.DataType.AIR_TEMPERATURE.value,
                  data=fg3.encode(fg3.AirTemperatureData(value=21.5))),
           tls.DT(channel=2,
                  type=fg3.DataType.RELATIVE_AIR_HUMIDITY.value,
                  data=fg3.encode(fg3.RelativeAirHumidityData(value=45)))]
    await conn.send(encode_res_msg(function_group=function_group,
                                   identifier=tls.ResIdentifier.RESULT_MESSAGE,
                                   dts=dts))

    events = [await event_queue.get(), await event_queue.get()]
    events = sorted(events, key=lambda i: i.type)

    assert_data_event(events[0], address, function_group, 1,
                      'AIR_TEMPERATURE', {'value': 21.5})
    assert_data_event(events[1], address, function_group, 2,
                      'RELATIVE_AIR_HUMIDITY', {'value': 45})

    assert event_queue.empty()

    await device.async_close()
    await slave.async_close()
    await eventer_client.async_close()


@pytest.mark.parametrize('dt_type, dt_data, event_error_type, event_error', [
    (fg3.DataType.ERROR,
     fg3.ErrorData(manufacturer_code=7,
                   ioc_error=True,
                   cm_error=False,
                   projection_error=True,
                   passive=False),
     'ERROR',
     {'manufacturer_code': 7,
      'ioc_error': True,
      'cm_error': False,
      'projection_error': True,
      'passive': False}),
    (fg3.DataType.ADDITIONAL_ERROR,
     fg3.AdditionalErrorData(manufacturer_code=7,
                             error=b'\x01\x02\x03\x04',
                             manufacturer_error=b'\x05\x06'),
     'ADDITIONAL_ERROR',
     {'manufacturer_code': 7,
      'error': b'\x01\x02\x03\x04',
      'manufacturer_error': b'\x05\x06'}),
])
async def test_error(port, dt_type, dt_data, event_error_type, event_error):
    address = 1
    function_group = 3
    dt_channel = 5

    event_queue = aio.Queue()
    conn_queue = aio.Queue()

    conf = get_conf(port, remote_addresses=[address])

    def on_query(params):
        events = [create_enable_event(address, True)]
        return hat.event.common.QueryResult(events, False)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait,
                                   query_cb=on_query)
    slave = await create_slave(conf, [address], conn_cb=conn_queue.put_nowait)
    device = await create_device(conf, eventer_client)

    await wait_remote_device_connected_event(event_queue, address)

    conn = await conn_queue.get()

    dt = tls.DT(channel=dt_channel,
                type=dt_type.value,
                data=fg3.encode(dt_data))
    await conn.send(encode_res_msg(function_group=function_group,
                                   identifier=tls.ResIdentifier.ERROR_MESSAGE,
                                   dts=[dt]))

    event = await event_queue.get()
    assert_error_event(event, address, function_group, dt_channel,
                       event_error_type, event_error)

    assert event_queue.empty()

    await device.async_close()
    await slave.async_close()
    await eventer_client.async_close()


@pytest.mark.parametrize(
    'function_group, event_command_type, event_command, dt_type, dt_data', [
        (254,
         'TIME_SYNCHRONISATION',
         {'summer_time': False,
          'hour': 13,
          'minute': 38,
          'second': 5,
          'day': 3,
          'month': 12,
          'year': 26,
          'day_of_week': 4},
         fg254.DataType.TIME_SYNCHRONISATION,
         fg254.encode(fg254.TimeSynchronisationData(summer_time=False,
                                                    hour=13,
                                                    minute=38,
                                                    second=5,
                                                    day=3,
                                                    month=12,
                                                    year=26,
                                                    day_of_week=4))),
        (254,
         'STATIC_DEVICE_CHARACTERISTICS',
         None,
         fg254.DataType.STATIC_DEVICE_CHARACTERISTICS,
         b''),
        (3,
         'OPERATING_PARAMETERS',
         {'acquisition_period_length': 60,
          'transmission_procedure': 'PERIODIC'},
         fg3.DataType.OPERATING_PARAMETERS,
         fg3.encode(fg3.OperatingParametersData(
             acquisition_period_length=60,
             transmission_procedure=fg3.TransmissionProcedure.PERIODIC))),
        (4,
         'SETTING_STATUS',
         {'display_principle': 'C',
          'setting_code': 13,
          'function': {
                'type': "ON",
                'status_error': True,
                'status_not_terminated': False,
                'indication_time': 14},
          'component_statuses': [1, 2, 3]},
         fg4.DataType.SETTING_STATUS,
         fg4.encode(fg4.SettingStatusData(
            display_principle=fg4.DisplayPrinciple.C,
            setting_code=13,
            function=fg4.Function(
                type=fg4.FunctionType.ON,
                status_error=True,
                status_not_terminated=False,
                indication_time=14),
            component_statuses=[1, 2, 3]))),
    ])
async def test_command(port, function_group, event_command_type, event_command,
                       dt_type, dt_data):
    address = 1
    dt_channel = 5
    session_id = 42

    event_queue = aio.Queue()
    conn_queue = aio.Queue()

    conf = get_conf(port, remote_addresses=[address])

    def on_query(params):
        events = [create_enable_event(address, True)]
        return hat.event.common.QueryResult(events, False)

    eventer_client = EventerClient(event_cb=event_queue.put_nowait,
                                   query_cb=on_query)
    slave = await create_slave(conf, [address], conn_cb=conn_queue.put_nowait)
    device = await create_device(conf, eventer_client)

    await wait_remote_device_connected_event(event_queue, address)

    conn = await conn_queue.get()

    event = create_command_event(address, function_group, dt_channel,
                                 session_id, event_command_type, event_command)
    await aio.call(device.process_event, event)

    data, _ = await aio.wait_for(conn.receive(), 0.5)
    msg = decode_req_msg(data)

    assert isinstance(msg, tls.ReqMsg)
    assert msg.function_group == function_group
    assert len(msg.dts) == 1
    assert msg.job_number

    dt = msg.dts[0]
    assert dt.channel == dt_channel
    assert dt.type == dt_type.value
    assert bytes(dt.data) == dt_data

    assert event_queue.empty()

    await device.async_close()
    await slave.async_close()
    await eventer_client.async_close()
