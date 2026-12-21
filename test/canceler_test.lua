require('luacov')
local testcase = require('testcase')
local assert = require('assert')
local encode_message = require('postgres.message').encode
local new_connection = require('postgres.connection').new
local parse_conninfo = require('postgres.conninfo')
local new_canceler = require('postgres.canceler').new
local unpack = unpack or table.unpack

function testcase.new()
    -- test that create new cancel object
    local conninfo = select(3, assert(parse_conninfo('')))
    local canceler, err = new_canceler(conninfo, 0, 0)
    assert.match(canceler, '^postgres%.canceler: ', false)
    assert.is_nil(err)

    -- test that return err if conninfo is invalid
    canceler, err = new_canceler('invalid conninfo', 0, 0)
    assert.is_nil(canceler)
    assert.match(err, 'invalid connection string')

    -- test that cannot connect to unknown host and port
    canceler = assert(new_canceler('postgres://127.0.0.1:1234', 0, 0))
    local ok, timeout
    ok, err, timeout = canceler:cancel()
    assert.is_false(ok)
    assert.match(err, 'ECONNREFUSED')
    assert.is_nil(timeout)
end

function testcase.cancel_send_failure()
    -- a server cannot make the send of cancel fail. the kernel completes the
    -- connection before the server accepts it, and cancel sends right after
    -- connecting, so the request is in the send buffer before a server that
    -- resets the connection on accept can do so. the request is 16 bytes, so
    -- it does not time out either. the client constructor that cancel holds
    -- as an upvalue is therefore replaced with one that returns a socket whose
    -- send method returns the results below.
    local conninfo = select(3, assert(parse_conninfo('')))
    local canceler = assert(new_canceler(conninfo, 0, 0))
    local cancel = canceler.cancel
    local idx, new_client
    for i = 1, math.huge do
        local name, v = debug.getupvalue(cancel, i)
        if name == nil or name == 'new_inet_client' then
            idx, new_client = i, v
            break
        end
    end
    assert(new_client, 'cancel has no new_inet_client upvalue')

    local results, nclose
    debug.setupvalue(cancel, idx, function()
        return {
            send = function()
                return unpack(results, 1, 3)
            end,
            close = function()
                nclose = nclose + 1
            end,
        }
    end)
    local ok, err = pcall(function()
        for _, v in ipairs({
            {
                -- net before 0.42.0 returns no values when the peer has closed
                results = {},
            },
            {
                -- net 0.42.0 or later returns len and err when the peer has closed
                results = {
                    0,
                    'EPIPE',
                },
                err = 'EPIPE',
            },
            {
                -- a timeout after a partial send
                results = {
                    3,
                    nil,
                    true,
                },
                timeout = true,
            },
        }) do
            results = v.results
            nclose = 0

            -- test that cancel returns false and closes the socket when sock:send
            -- reports a failure
            local ok, err, timeout = canceler:cancel()
            assert.is_false(ok)
            assert.equal(err, v.err)
            assert.equal(timeout, v.timeout)
            assert.equal(nclose, 1)
        end
    end)
    debug.setupvalue(cancel, idx, new_client)
    if not ok then
        error(err, 0)
    end
end

function testcase.cancel()
    local c = assert(new_connection())
    local canceler = assert(c:get_cancel())

    -- test that send cancel request
    local ok, err, timeout = c:send(encode_message.query('SELECT pg_sleep(4)'))
    assert.is_true(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)
    -- cancel running query
    ok, err, timeout = canceler:cancel()
    assert.is_true(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)
    -- confirm that query is canceled
    local msg
    msg, err, timeout = c:next()
    assert.match(msg, 'postgres%.message%.row_description: ', false)
    assert.is_nil(err)
    assert.is_nil(timeout)
    local rows = assert(msg:get_rows())
    ok, err, timeout = rows:next()
    assert.is_false(ok)
    assert.match(err, 'cancel.* user request', false)
    assert.is_nil(timeout)
end
