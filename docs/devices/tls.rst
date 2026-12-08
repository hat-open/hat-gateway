TLS devices
===========

TLS master
----------

TLS master device configuration is specified by
``hat-gateway://tls.yaml#/$defs/master``.

According to :ref:`gateway specification <gateway>`, all TLS master device
event types have a::

    gateway/tls_master/<device_name>/<source>/...

prefix, where ``<source>`` can be ``gateway`` or ``system``. Together with TLS
specific events, generic `enable` and `running` events are also supported.
Specific events are defined in the following sections.

When a TLS master device is enabled, it starts a connection establishment loop.
The device will try to connect to one of the configured remote slaves in the
order defined by the configuration. Once the connection to a remote slave is
established, the connection loop is temporarily paused and the status of the
new connection is monitored. If the connection breaks, the connection loop is
resumed, repeating the process. On each change in connection status the rest of
the system is notified with an appropriate gateway 'status' event.

The implementation of the TLS master device is based on transparent mapping of
TLS request/response messages to system/gateway events. The following are the
supported TLS messages:

    * Error response

        When the master receives a TLS error message, it will generate a
        gateway 'error' event.

    * Data response

        When the master receives a TLS data response message, it will generate
        a system 'data' event. A data response message is any response that
        does not contain errors.

    * Command request

        When the master receives system 'command' event, it will send a TLS
        command request message.


Gateway events
''''''''''''''

Events registered by the gateway have their event types starting with::

    gateway/tls_master/<device_name>/gateway...

Available gateway events are:

    * .../status

        Represents a change in the connection status. Upon enabling the device,
        new ``CONNECTING`` status should be registered. Once the device is
        disabled, the ``DISCONNECTED`` status should be assumed regardless of
        the last registered `status` event (the registration of
        ``DISCONNECTED`` status event while the device is being disabled is
        mandatory but should not be relied upon).

        The source timestamp on events of this type is set to ``None``.

        The payload of these events is specified by:
        ``hat-gateway://tls.yaml#/$defs/events/master/gateway/status``.

    * .../remote_device/<device_address>/status

        Represents a change in remote device connection status. Once a serial
        endpoint is opened and a remote device is enabled, new event of this
        type with the status ``CONNECTING`` should be registered. Once the
        device is disabled or the remote device is disabled, an event with
        status ``DISCONNECTED`` should be registered regardless of the last
        registered `status` event (registration of ``DISCONNECTED`` status
        event while the device is being disabled or the remote device is being
        disabled is mandatory but should not be relied upon.

        The source timestamp on events of this type is set to ``None``.

        The payload of these events is specified by:
        ``hat-gateway://tls.yaml#/$defs/events/master/gateway/status``.

    * .../remote_device/<device_address>/error/<function_group>/<dt_channel>

        Represents a received TLS error message.

        Source timestamp is dependent on the existence of TLS time.
        If TLS time is not available, source timestamp is ``None``.

        The payload `session_id` is paired with TLS specific `job_number`
        property, where two or more messages that have the same `job_number`
        have the same `session_id`.

        The payload of these events is specified by:
        ``hat-gateway://tls.yaml#/$defs/events/master/gateway/error``.

    * .../remote_device/<device_address>/data/<function_group>/<dt_channel>

        Represents a received TLS data message.

        Source timestamp is dependent on the existence of TLS time.
        If TLS time is not available, source timestamp is ``None``.

        The payload `session_id` is paired with TLS specific `job_number`
        property, where two or more messages that have the same `job_number`
        have the same `session_id`.

        The payload of these events is specified by:
        ``hat-gateway://tls.yaml#/$defs/events/master/gateway/data``.


System events
'''''''''''''

Events registered by other Hat components, which are consumed by the gateway,
have the following event type prefix::

    gateway/tls_master/<device_name>/system/...

Available system events are:

    * .../remote_device/<device_address>/command/<function_group>/<dt_channel>

        Represents an instruction for sending a TLS command message.

        Source timestamp is set to ``None``.

        The payload of these events is specified by:
        ``hat-gateway://tls.yaml#/$defs/events/master/system/command``.


    * .../remote_device/<device_address>/enable

        Represents a request for enabling/disabling a remote device.

        The source timestamp is set to ``None``.

        The payload of these events is specified by:
        ``hat-gateway://tls.yaml#/$defs/events/master/system/enable``.
