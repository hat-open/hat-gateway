import asyncio
import itertools

import pytest

from hat import aio
from hat import json
from hat import util
from hat.drivers import net
from hat.drivers import tls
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
             remote_addresses=[],
             response_timeout=0.1,
             status_delay=1,
             time_sync_delay=60,
             reconnect_delay=0.01):

    return {
        'name': '',
        'host': '127.0.0.1',
        'port': port,
        'reconnect_delay': reconnect_delay,
        'remote_devices': [{'address': address,
                            'response_timeout': response_timeout,
                            'status_delay': status_delay,
                            'reconnect_delay': reconnect_delay,
                            'time_sync_delay': time_sync_delay}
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


def assert_status_event(event, status, address=None):
    if address is None:
        assert event.type == (*event_type_prefix, 'gateway', 'status')
    else:
        assert event.type == (*event_type_prefix, 'gateway', 'remote_device',
                              str(address), 'status')
    assert event.source_timestamp is None
    assert event.payload.data == status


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
