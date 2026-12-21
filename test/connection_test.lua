require('luacov')
local testcase = require('testcase')
local assert = require('assert')
local new_connection = require('postgres.connection').new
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

