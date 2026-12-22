require('luacov')
local testcase = require('testcase')
local assert = require('assert')
local decode = require('postgres.message').decode
local htonl = require('postgres.htonl')
local htons = require('postgres.htons')

function testcase.decode()
    local body = htons(1) .. htonl(5) .. 'hello'
    local s = 'D' .. htonl(4 + #body) .. body

    -- test that decode the message at the head
    for _, v in ipairs({
        s,
        s .. 'Z',
    }) do
        local msg, err, again, required = decode(v)
        assert.equal(msg.type, 'DataRow')
        assert.equal(msg.values, {
            'hello',
        })
        assert.equal(msg.consumed, #s)
        assert.is_nil(err)
        assert.is_nil(again)
        assert.is_nil(required)
    end

    -- test that return the size of the header until it is received, and the size
    -- of the message after that
    for i = 0, #s - 1 do
        local msg, err, again, required = decode(s:sub(1, i))
        assert.is_nil(msg)
        assert.is_nil(err)
        assert.is_true(again)
        assert.equal(required, i < 5 and 5 or #s)
    end

    -- test that return an error if the message type is unknown
    local msg, err, again, required = decode('?')
    assert.is_nil(msg)
    assert.match(err, 'unknown message type')
    assert.is_nil(again)
    assert.is_nil(required)

    -- test that return an error if the length is invalid
    msg, err, again, required = decode('D' .. htonl(3))
    assert.is_nil(msg)
    assert.match(err, 'invalid DataRow message')
    assert.is_nil(again)
    assert.is_nil(required)
end
