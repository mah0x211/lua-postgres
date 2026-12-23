require('luacov')
local testcase = require('testcase')
local assert = require('assert')
local new_connection = require('postgres.connection').new
local new_pair = require('net.stream.unix').pair
local htonl = require('postgres.htonl')
local htons = require('postgres.htons')
local find = string.find
local rep = string.rep
local encode_message = require('postgres.message').encode

function testcase.new()
    -- test that create new connection
    local c = assert(new_connection())
    assert.match(c, '^postgres%.connection: ', false)

    -- test that create new connection with sec
    c = assert(new_connection(nil, 1.0))
    assert.match(c, '^postgres%.connection: ', false)
end

function testcase.close()
    local c = assert(new_connection())

    -- test that close method can be called any times
    local ok, err, timeout = c:close()
    assert.is_true(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)

    ok, err, timeout = c:close()
    assert.is_true(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)
end

--- run a query that returns one column and read all of its rows
--- @param c postgres.connection
--- @param query string
--- @return string[] values
local function select_values(c, query)
    local res = assert(c:query(query))
    local rows = assert(res:get_rows())
    local values = {}
    while rows:next() do
        values[#values + 1] = select(2, rows:read())
    end
    return values
end

--- create a connection that receives the messages written to the peer socket
--- instead of the messages of the server
--- @return postgres.connection c
--- @return net.stream.unix.Socket peer
local function new_paired_connection()
    local c = assert(new_connection())
    c.sock:close()
    local pair = assert(new_pair())
    c.sock = pair[1]
    c.ready_for_query = nil
    return c, pair[2]
end

--- encode a DataRow message that has one column
--- @param val string
--- @return string msg
local function data_row(val)
    local body = htons(1) .. htonl(#val) .. val
    return 'D' .. htonl(4 + #body) .. body
end

function testcase.recv_fragmented_message()
    local c, peer = new_paired_connection()
    local s = data_row('hello')

    -- test that a message is kept until the rest of it is received
    assert(c:set_recv_timeout(0.05))
    for i = 1, #s - 1 do
        assert(peer:send(s:sub(i, i)))
        local msg, err, timeout = c:recv()
        assert.is_nil(msg)
        assert.is_nil(err)
        assert.is_true(timeout)
    end

    -- test that the following message is not lost
    assert(peer:send(s:sub(-1) .. data_row('world')))
    for _, val in ipairs({
        'hello',
        'world',
    }) do
        local msg, err, timeout = c:recv()
        assert.is_nil(err)
        assert.is_nil(timeout)
        assert.equal(msg.type, 'DataRow')
        assert.equal(msg.values, {
            val,
        })
    end

    -- test that all return values are nil if the peer closes the connection in
    -- the middle of a message
    assert(peer:send(s:sub(1, 8)))
    peer:close()
    for _ = 1, 2 do
        local msg, err, timeout = c:recv()
        assert.is_nil(msg)
        assert.is_nil(err)
        assert.is_nil(timeout)
    end
    c:close(true)
end

function testcase.recv_large_message()
    local c = assert(new_connection())
    local size = 2 * 1024 * 1024
    local res = assert(c:query("SELECT repeat('x', " .. size .. "), 'tail'"))
    local rows = assert(res:get_rows())

    -- test that the memory allocated to receive a message is proportional to its
    -- size. it is about 5 to 12 times the size, depending on the Lua version. if
    -- the received data is joined for every chunk, it is more than 200 times.
    -- the garbage collector is stopped to measure it.
    collectgarbage('collect')
    collectgarbage('stop')
    local before = collectgarbage('count')
    local ok = rows:next()
    local allocated = (collectgarbage('count') - before) * 1024
    collectgarbage('restart')
    assert.is_true(ok)
    assert.less(allocated, size * 50)

    -- test that the values are received correctly
    local _, val = rows:read()
    assert.equal(#val, size)
    assert.is_nil(find(val, '[^x]'))
    _, val = rows:read()
    assert.equal(val, 'tail')
    assert.is_false(rows:next())
    assert.equal(rows.complete.nrow, 1)
    c:close()
end

function testcase.query_after_parameterized_query()
    local c = assert(new_connection())
    local params = {
        a = 'foo',
    }

    -- test that the connection is ready after reading the result of a
    -- parameterized query, whether it returns rows or not
    assert(c:query('CREATE TEMP TABLE param_tbl (id text)'))
    for _, qry in ipairs({
        'INSERT INTO param_tbl VALUES (${a})',
        'SELECT id FROM param_tbl WHERE id = ${a}',
    }) do
        for _ = 1, 3 do
            local res, err, timeout = c:query(qry, params)
            assert.is_nil(err)
            assert.is_nil(timeout)
            local rows = res:get_rows()
            if rows then
                assert.is_true(rows:next())
                assert.is_true(rows:close())
            else
                assert.equal(res.type, 'CommandComplete')
            end
        end
        assert.is_true(c:wait_ready())
        assert.equal(c:status(), 'idle')
    end

    -- test that a query without parameters can be sent after that
    assert(assert(c:query('SELECT ${a}', params)):get_rows():close())
    assert.equal(select_values(c, 'SELECT 1'), {
        '1',
    })
    c:close()
end

function testcase.commit_error_of_parameterized_query()
    local c = assert(new_connection())
    assert(c:query([[
        CREATE TEMP TABLE deferred_tbl (
            id text UNIQUE DEFERRABLE INITIALLY DEFERRED
        )
    ]]))

    -- test that ErrorResponse is returned instead of CommandComplete if the
    -- commit fails. a deferred constraint is checked on commit.
    local params = {
        a = 'foo',
    }
    local res = assert(c:query('INSERT INTO deferred_tbl VALUES (${a}), (${a})',
                               params))
    assert.equal(res.type, 'ErrorResponse')
    assert.match(res.message, 'duplicate key value')
    assert.equal(c:error_message(), res)
    assert.equal(assert(c:next()).type, 'ReadyForQuery')

    -- test that rows report the error as well
    for _, method in ipairs({
        'next',
        'close',
    }) do
        res = assert(c:query(
                         'INSERT INTO deferred_tbl VALUES (${a}), (${a}) RETURNING id',
                         params))
        assert.equal(res.type, 'RowDescription')
        local rows = assert(res:get_rows())
        assert.is_true(rows:next())
        assert.is_true(rows:next())
        local ok, err, timeout = rows[method](rows)
        assert.is_false(ok)
        assert.match(err, 'duplicate key value')
        assert.is_nil(timeout)
        assert.is_nil(rows.complete)
        assert.is_true(c:wait_ready())
    end

    -- test that CommandComplete and ReadyForQuery are returned if the commit
    -- succeeds
    res = assert(c:query('INSERT INTO deferred_tbl VALUES (${a})', params))
    assert.equal(res.type, 'CommandComplete')
    assert.is_nil(c:status())
    assert.equal(assert(c:next()).type, 'ReadyForQuery')
    assert.equal(c:status(), 'idle')
    c:close()
end

function testcase.recv_after_command_complete()
    local function message(typ, body)
        return typ .. htonl(4 + #body) .. body
    end
    local complete = message('C', 'INSERT 0 1\0')
    local notice = message('N', 'SNOTICE\0VNOTICE\0C00000\0Mhello\0\0')
    local failure = message('E', 'SERROR\0VERROR\0C23505\0Mfailed\0\0')
    local ready = message('Z', 'I')
    local c, peer = new_paired_connection()
    local nnotice = 0
    c:set_notice_receiver(function()
        nnotice = nnotice + 1
    end)
    assert(c:set_recv_timeout(0.05))

    -- test that CommandComplete of an extended query is not returned until the
    -- following message is received, even if a notice is received
    c.is_extended_query = true
    for _, s in ipairs({
        complete,
        notice,
        failure:sub(1, 8),
    }) do
        assert(peer:send(s))
        local msg, err, timeout = c:recv()
        assert.is_nil(msg)
        assert.is_nil(err)
        assert.is_true(timeout)
    end
    assert.equal(nnotice, 1)
    assert(peer:send(failure:sub(9) .. ready))
    local msg = assert(c:recv())
    assert.equal(msg.type, 'ErrorResponse')
    assert.equal(msg.message, 'failed')
    assert.equal(assert(c:recv()).type, 'ReadyForQuery')

    -- test that CommandComplete is returned if ReadyForQuery follows it
    c.ready_for_query = nil
    c.is_extended_query = true
    assert(peer:send(complete .. notice .. ready))
    msg = assert(c:recv())
    assert.equal(msg.type, 'CommandComplete')
    assert.equal(msg.conn, c)
    assert.equal(nnotice, 2)
    assert.equal(assert(c:recv()).type, 'ReadyForQuery')

    -- test that a notification that precedes ReadyForQuery is passed to the
    -- receiver only once, even if it times out after the notification
    local payloads = {}
    c:set_notification_receiver(function(v)
        payloads[#payloads + 1] = v.payload
    end)
    c.ready_for_query = nil
    c.is_extended_query = true
    assert(peer:send(complete .. message('A', htonl(1) .. 'ch\0msg\0')))
    local res, err, timeout = c:recv()
    assert.is_nil(res)
    assert.is_nil(err)
    assert.is_true(timeout)
    assert(peer:send(ready))
    assert.equal(assert(c:recv()).type, 'CommandComplete')
    assert.equal(assert(c:recv()).type, 'ReadyForQuery')
    assert.equal(payloads, {
        'msg',
    })

    -- test that CommandComplete of a simple query is returned immediately
    c.ready_for_query = nil
    assert(peer:send(complete))
    assert.equal(assert(c:recv()).type, 'CommandComplete')

    -- test that CommandComplete is not returned if the peer closes the
    -- connection before the following message, the result is unknown
    c.is_extended_query = true
    assert(peer:send(complete))
    peer:close()
    for _ = 1, 2 do
        msg, err, timeout = c:recv()
        assert.is_nil(msg)
        assert.is_nil(err)
        assert.is_nil(timeout)
    end
    c:close(true)
end

function testcase.set_notification_receiver()
    local c = assert(new_connection())
    local other = assert(new_connection())
    -- send the notifications, and wait until the server delivers them to the
    -- idle connection
    local function notify(...)
        for _, payload in ipairs({
            ...,
        }) do
            assert(other:query(("NOTIFY test_ch, '%s'"):format(payload)))
            assert(other:wait_ready())
        end
        assert(other:query('SELECT pg_sleep(0.1)'))
        assert(other:wait_ready())
    end
    assert(c:set_recv_timeout(2))
    assert(c:query('LISTEN test_ch'))
    assert(c:wait_ready())

    local msgs = {}
    local function receiver(msg)
        msgs[#msgs + 1] = {
            type = msg.type,
            pid = msg.pid,
            channel = msg.channel,
            payload = msg.payload,
        }
    end
    local function notification(pid, payload)
        return {
            type = 'NotificationResponse',
            pid = pid,
            channel = 'test_ch',
            payload = payload,
        }
    end

    -- test that the notifications do not affect the response to a query,
    -- regardless of whether the receiver is set
    for _, fn in ipairs({
        false,
        receiver,
    }) do
        c:set_notification_receiver(fn or nil)
        msgs = {}

        -- simple query
        notify('a', 'b')
        assert.equal(select_values(c, 'SELECT 1'), {
            '1',
        })
        assert.equal(assert(c:next()).type, 'ReadyForQuery')

        -- parameterized query
        notify('c')
        local res = assert(c:query('SELECT ${v}', {
            v = 'foo',
        }))
        assert.equal(res.type, 'RowDescription')
        assert.is_true(c:wait_ready())

        -- ping
        notify('d')
        assert.is_true(c:ping())

        -- notification sent by the connection itself
        res = assert(c:query("NOTIFY test_ch, 'e'"))
        assert.equal(res.type, 'CommandComplete')
        assert.equal(assert(c:next()).type, 'ReadyForQuery')

        assert.equal(msgs, fn and {
            notification(other:backend_pid(), 'a'),
            notification(other:backend_pid(), 'b'),
            notification(other:backend_pid(), 'c'),
            notification(other:backend_pid(), 'd'),
            notification(c:backend_pid(), 'e'),
        } or {})
    end

    -- test that the receiver is removed
    c:set_notification_receiver()
    msgs = {}
    notify('f')
    assert.is_true(c:ping())
    assert.equal(msgs, {})

    -- test that throws an error if the receiver is invalid
    local err = assert.throws(c.set_notification_receiver, c, 'foo')
    assert.match(err, 'notificationfn must be function or nil')
    c:close()
    other:close()
end

function testcase.wait_ready()
    local c = assert(new_connection())

    -- test that unread messages are discarded by one call
    for _, qry in ipairs({
        'SELECT generate_series(1, 1000)',
        'SELECT 1; SELECT 2; SELECT 3',
    }) do
        for _, method in ipairs({
            'wait_ready',
            'close',
        }) do
            local res = assert(c:query(qry))
            assert.is_true(assert(res:get_rows()):next())
            local ok, err, timeout
            if method == 'close' then
                ok, err, timeout = res:close()
            else
                ok, err, timeout = c:wait_ready()
            end
            assert.is_true(ok)
            assert.is_nil(err)
            assert.is_nil(timeout)
            assert.equal(c:status(), 'idle')
        end
    end

    -- test that the next query can be sent without reading the result
    for _, params in ipairs({
        {},
        {
            a = 'foo',
        },
    }) do
        local qry = params.a and 'SELECT ${a} FROM generate_series(1, 5)' or
                        'SELECT generate_series(1, 5)'
        assert(c:query(qry, params))
        assert.equal(select_values(c, 'SELECT 1'), {
            '1',
        })
    end

    -- test that an unread error does not fail, and can be retrieved
    assert.is_nil(c:error_message())
    assert(c:query('SELECT 1; SELECT 1/0'))
    assert.is_true(c:wait_ready())
    assert.match(c:error_message().message, 'division by zero')
    assert.equal(c:status(), 'idle')
    c:close()

    -- test that it can be resumed after a timeout
    local peer
    c, peer = new_paired_connection()
    assert(c:set_recv_timeout(0.05))
    assert(peer:send(data_row('hello') .. data_row('world')))
    local ok, err, timeout = c:wait_ready()
    assert.is_false(ok)
    assert.is_nil(err)
    assert.is_true(timeout)
    assert(peer:send(data_row('foo') .. 'Z' .. htonl(5) .. 'I'))
    assert.is_true(c:wait_ready())

    -- test that return false if the peer has closed
    c.ready_for_query = nil
    assert(peer:send(data_row('hello')))
    peer:close()
    ok, err, timeout = c:wait_ready()
    assert.is_false(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)
    c:close(true)
end

function testcase.send_failure()
    local c = assert(new_connection())
    local admin = assert(new_connection())

    -- terminate the backend of c and read until the server closes the socket
    assert.equal(select_values(admin, 'SELECT pg_terminate_backend(' ..
                                   c.backend_key_data.pid .. ')'), {
        't',
    })
    assert(c:set_recv_timeout(5))
    repeat
        local s, err, timeout = c.sock:recv()
        assert.is_nil(err)
        assert.is_nil(timeout)
    until not s

    -- test that send returns false once the server has reset the connection.
    -- the first send after the server closed is accepted by the kernel and
    -- answered with a reset, so send is repeated until it fails.
    local ok, err, timeout
    for _ = 1, 20 do
        ok, err, timeout = c:send(encode_message.query('SELECT 1'))
        if not ok then
            break
        end
        select_values(admin, 'SELECT pg_sleep(0.05)')
    end
    assert.is_false(ok)
    assert.is_nil(timeout)
    if err ~= nil then
        -- net 0.42.0 or later returns the error, while earlier versions
        -- return no values when the peer has closed
        local s = tostring(err)
        assert(find(s, 'EPIPE', 1, true) or find(s, 'ECONNRESET', 1, true), s)
    end
    c:close(true)

    -- test that send returns false when only part of a message is sent before
    -- the send timeout. the backend does not read the socket during pg_sleep,
    -- and the message is larger than the socket buffers of both peers.
    c = assert(new_connection())
    assert(c:send(encode_message.query('SELECT pg_sleep(2)')))
    assert(c:set_send_timeout(0.2))
    ok, err, timeout = c:send(encode_message.query("SELECT '" ..
                                                       rep('x', 32 * 1024 * 1024) ..
                                                       "'"))
    assert.is_false(ok)
    assert.is_nil(err)
    assert.is_true(timeout)
    c:close(true)
    admin:close()
end

function testcase.close_after_partial_send()
    -- the peer does not read, so that the message fills the socket buffers
    local c, peer = new_paired_connection()
    assert(peer:send('Z' .. htonl(5) .. 'I'))
    assert(c:wait_ready())
    assert.equal(c:status(), 'idle')
    assert(c:set_send_timeout(0.05))
    local res, err, timeout = c:query("SELECT '" .. rep('x', 32 * 1024 * 1024) ..
                                          "'")
    assert.is_nil(res)
    assert.is_nil(err)
    assert.is_true(timeout)

    -- test that the connection is closed
    assert.is_false(c:is_connected())
    assert.is_nil(c:status())

    -- test that the following operations fail without waiting for a response
    res, err, timeout = c:query('SELECT 1')
    assert.is_nil(res)
    assert.match(err, 'connection is closed')
    assert.is_nil(timeout)
    for _, method in ipairs({
        'ping',
        'wait_ready',
        'flush',
    }) do
        local ok
        ok, err, timeout = c[method](c)
        assert.is_false(ok)
        assert.match(err, 'connection is ')
        assert.is_nil(timeout)
    end
    assert.is_true(c:close())
    peer:close()

    -- test that close returns false if the terminate message has been sent
    -- partially. the message is too small to fill the socket buffers, so the
    -- result of the socket is replaced.
    c = assert(new_connection())
    local sock = c.sock
    local nclose = 0
    c.sock = {
        send = function()
            return 1, nil, true
        end,
        close = function()
            nclose = nclose + 1
            return sock:close()
        end,
    }
    local ok
    ok, err, timeout = c:close()
    assert.is_false(ok)
    assert.is_nil(err)
    assert.is_true(timeout)
    assert.is_false(c:is_connected())
    assert.equal(nclose, 1)
end

function testcase.usable_after_unsent_timeout()
    local c = assert(new_connection())

    -- test that the connection can be used if the send has timed out before
    -- sending anything. this depends on the state of the socket buffer, so the
    -- result of the socket is replaced.
    local sock = c.sock
    c.sock = {
        send = function()
            return 0, nil, true
        end,
    }
    local res, err, timeout = c:query('SELECT 1')
    c.sock = sock
    assert.is_nil(res)
    assert.is_nil(err)
    assert.is_true(timeout)
    assert.equal(c:status(), 'idle')
    assert.equal(select_values(c, 'SELECT 1'), {
        '1',
    })
    c:close()
end

function testcase.flush()
    local c = assert(new_connection())
    assert(c:set_recv_timeout(1))

    -- test that the flush does not change the state of the connection
    for _, v in ipairs({
        {
            status = 'idle',
        },
        {
            query = 'BEGIN',
            status = 'transaction',
        },
        {
            query = 'SELECT 1/0',
            status = 'failed_transaction',
        },
        {
            query = 'ROLLBACK',
            status = 'idle',
        },
    }) do
        if v.query then
            assert(c:query(v.query))
            assert(c:wait_ready())
        end
        assert.is_true(c:flush())
        assert.equal(c:status(), v.status)
        assert.is_true(c:wait_ready())
    end

    -- test that the connection can be used after the flush
    assert.equal(select_values(c, 'SELECT 1'), {
        '1',
    })

    -- test that the connection does not become ready by the flush while the
    -- response is not read
    assert(c:query('SELECT 1'))
    assert.is_true(c:flush())
    assert.is_nil(c:status())
    assert.is_true(c:wait_ready())
    assert.equal(c:status(), 'idle')
    c:close()
end

function testcase.get_cancel()
    local c = assert(new_connection())

    -- test that get a cancel object
    local cancel, err = c:get_cancel()
    assert.is_nil(err)
    assert.match(cancel, '^postgres%.canceler: ', false)
end

function testcase.replace_named_params()
    local c = assert(new_connection())

    -- test that replace named parameters to positional parameters
    local params = {
        'hello',
        foo = 'foo',
        bar = {
            1,
            'bar',
            {
                11,
                12,
            },
            2,
        },
        baz = 'baz',
    }
    local qry, err, newparams = c:replace_named_params(
                                    'SELECT ${foo}, ${bar}, ${baz}, ${foo}, ${bar}, ${unknown}',
                                    params)
    assert.equal(qry,
                 'SELECT $2, $3, $4, {$5, $6}, $7, $8, $2, $3, $4, {$5, $6}, $7, $9')
    assert.equal(newparams, {
        'hello',
        'foo',
        '1',
        'bar',
        '11',
        '12',
        '2',
        'baz',
        'NULL',
    })
    assert.is_nil(err)
end

function testcase.list_params()
    local c = assert(new_connection())

    -- the order of traversal by next() is not specified. it differs from the
    -- order of the indices if the values are not stored in the array part
    local unordered = {
        [5] = 'e',
        [4] = 'd',
        [3] = 'c',
        [2] = 'b',
        [1] = 'a',
    }
    for _, v in ipairs({
        -- test that false does not terminate the list
        {
            list = {
                true,
                false,
                true,
            },
            qry = '$1, $2, $3',
            params = {
                'TRUE',
                'FALSE',
                'TRUE',
            },
        },
        {
            list = {
                false,
            },
            qry = '$1',
            params = {
                'FALSE',
            },
        },
        {
            list = {
                1,
                {
                    false,
                    2,
                },
                false,
                {},
                3,
            },
            qry = '$1, {$2, $3}, $4, {}, $5',
            params = {
                '1',
                'FALSE',
                '2',
                'FALSE',
                '3',
            },
        },
        -- test that values are sorted by their indices
        {
            list = unordered,
            qry = '$1, $2, $3, $4, $5',
            params = {
                'a',
                'b',
                'c',
                'd',
                'e',
            },
        },
        {
            list = {
                unordered,
                'f',
            },
            qry = '{$1, $2, $3, $4, $5}, $6',
            params = {
                'a',
                'b',
                'c',
                'd',
                'e',
                'f',
            },
        },
        -- test that values that are not in the sequence are placed after it
        {
            list = {
                1,
                2,
                foo = 'foo',
            },
            qry = '$1, $2, $3',
            params = {
                '1',
                '2',
                'foo',
            },
        },
    }) do
        local qry, err, params = c:replace_named_params('${list}', {
            list = v.list,
        })
        assert.is_nil(err)
        assert.equal(qry, v.qry)
        assert.equal(params, v.params)
    end

    -- test that false in the list is used by the server
    local res = assert(c:query([[
        SELECT COUNT(*) FROM (VALUES (true), (false)) t(b) WHERE b IN (${list})
    ]], {
        list = {
            true,
            false,
        },
    }))
    local rows = assert(res:get_rows())
    assert(rows:next())
    assert.equal(select(2, rows:read()), '2')
    assert(c:wait_ready())

    -- test that an unsupported value in the list is an error
    local qry, err = c:replace_named_params('${list}', {
        list = {
            false,
            function()
            end,
        },
    })
    assert.is_nil(qry)
    assert.match(err, 'invalid parameter "list": data type "function"')
    c:close()
end

function testcase.number_params()
    local c = assert(new_connection())

    -- test that numbers are converted without changing the value
    for _, v in ipairs({
        {
            0.1,
            '0.1',
        },
        {
            -1.5,
            '-1.5',
        },
        {
            0.1 + 0.2,
            '0.30000000000000004',
        },
        {
            1 / 3,
            '0.3333333333333333',
        },
        {
            0.123456789012345,
            '0.123456789012345',
        },
        {
            1234567890123456,
            '1234567890123456',
        },
        {
            10 / 2,
            '5',
        },
        {
            -1 / math.huge,
            '-0',
        },
        {
            1e14,
            '100000000000000',
        },
        {
            2 ^ 60,
            '1152921504606846976',
        },
        {
            -2 ^ 63,
            '-9223372036854775808',
        },
        {
            2 ^ 63,
            '9.223372036854776e+18',
        },
        {
            1e100,
            '1e+100',
        },
    }) do
        local val, str = v[1], v[2]
        local _, err, params = c:replace_named_params('${v}, ${list}', {
            v = val,
            list = {
                val,
            },
        })
        assert.is_nil(err)
        assert.equal(params, {
            str,
            str,
        })

        -- test that the server receives the same value
        local res = assert(c:query('SELECT ${v}::float8', {
            v = val,
        }))
        local rows = assert(res:get_rows())
        assert(rows:next())
        assert.equal(tonumber((select(2, rows:read()))), val)
        assert(c:wait_ready())
    end

    -- test that floating point numbers in the range of bigint can be used as an
    -- integer
    for _, v in ipairs({
        {
            10 / 2,
            '5',
        },
        {
            1e14,
            '100000000000000',
        },
        {
            2 ^ 60,
            '1152921504606846976',
        },
        {
            -2 ^ 63,
            '-9223372036854775808',
        },
    }) do
        local res = assert(c:query('SELECT ${v}::bigint::text', {
            v = v[1],
        }))
        local rows = assert(res:get_rows())
        assert(rows:next())
        assert.equal(select(2, rows:read()), v[2])
        assert(c:wait_ready())
    end

    -- test that integers that cannot be represented by a floating point number
    -- are not changed
    if math.maxinteger then
        local _, _, params = c:replace_named_params('${v}', {
            v = math.maxinteger,
        })
        assert.equal(params, {
            '9223372036854775807',
        })
    end

    -- test that infinity can be converted
    for str, val in pairs({
        ['Infinity'] = math.huge,
        ['-Infinity'] = -math.huge,
    }) do
        local res = assert(c:query('SELECT ${v}::float8', {
            v = val,
        }))
        local rows = assert(res:get_rows())
        assert(rows:next())
        assert.equal(select(2, rows:read()), str)
        assert(c:wait_ready())
    end

    -- test that NaN can be converted regardless of its sign. the sign of 0 / 0
    -- depends on the platform, so use both signs
    local nan = 0 / 0
    for _, val in ipairs({
        nan,
        -nan,
    }) do
        local res = assert(c:query('SELECT ${v}::float8, ${v}::numeric', {
            v = val,
        }))
        local rows = assert(res:get_rows())
        assert(rows:next())
        assert.equal(select(2, rows:read()), 'NaN')
        assert.equal(select(2, rows:read()), 'NaN')
        assert(c:wait_ready())
    end
    c:close()
end

function testcase.query()
    local c = assert(new_connection())

    -- test that send query with parameters and get result
    local res, err, timeout = c:query([[
        SELECT ${foo}, ${bar}, ${baz}, $1, ${foo}
    ]], {
        foo = 'foo',
        bar = 'bar',
        baz = 'baz',
        'hello',
    })
    assert.match(res, '^postgres%.message%.row_description: ', false)
    assert.is_nil(err)
    assert.is_nil(timeout)

    local rows = assert(res:get_rows())
    local cols = {}
    assert(rows:next())
    for _ = 1, 5 do
        local field, val = rows:read()
        cols[field.col] = val
    end
    assert.equal(cols, {
        'foo',
        'bar',
        'baz',
        'hello',
        'foo',
    })
    assert.is_false(rows:next())
    assert.match(rows.complete, '^postgres%.message%.command_complete: ', false)
end

function testcase.ping()
    local c = assert(new_connection())

    -- test that ping
    local ok, err, timeout = c:ping()
    assert.is_true(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)
end

function testcase.next()
    local c = assert(new_connection())

    -- test that send multiple queries and get messages
    local msg, err, timeout = c:query([[
        CREATE TEMP TABLE test_tbl (
            id serial,
            str varchar,
            num integer
        );
        SELECT * FROM test_tbl;
    ]])
    assert.match(msg, '^postgres%.message%.command_complete: ', false)
    assert.is_nil(err)
    assert.is_nil(timeout)
    assert.equal(msg.tag, 'CREATE TABLE')

    -- test that get next message
    msg, err, timeout = c:next()
    assert.match(msg, '^postgres%.message%.row_description: ', false)
    assert.is_nil(err)
    assert.is_nil(timeout)
end

function testcase.set_recv_timeout()
    local c = assert(new_connection())

    -- test that set recv timeout
    local ok, err = c:set_recv_timeout(5)
    assert.is_true(ok)
    assert.is_nil(err)

    -- test that set recv timeout with zero value
    ok, err = c:set_recv_timeout(0)
    assert.is_true(ok)
    assert.is_nil(err)

    -- test that set recv timeout with float value
    ok, err = c:set_recv_timeout(1.5)
    assert.is_true(ok)
    assert.is_nil(err)

    -- test that recv timeout works
    local res, timeout
    res, err, timeout = c:query('SELECT pg_sleep(2)')
    assert.is_nil(res)
    assert.is_nil(err)
    assert.is_true(timeout)

    -- after timeout, the connection should be closed manually
    assert(c:close())
end

function testcase.set_send_timeout()
    local c = assert(new_connection())

    -- test that set send timeout
    local ok, err = c:set_send_timeout(5)
    assert.is_true(ok)
    assert.is_nil(err)

    -- test that set send timeout with zero value
    ok, err = c:set_send_timeout(0)
    assert.is_true(ok)
    assert.is_nil(err)

    -- test that set send timeout with float value
    ok, err = c:set_send_timeout(1.5)
    assert.is_true(ok)
    assert.is_nil(err)

    -- NOTE: It is difficult to test that send timeout works.
end

