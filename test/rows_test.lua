require('luacov')
local testcase = require('testcase')
local assert = require('assert')
local new_connection = require('postgres.connection').new

function testcase.close()
    local c = assert(new_connection())
    local res = assert(c:query([[
        SELECT 1 AS a, 2 AS b, TRUE AS c
    ]]))

    -- test that return postgres.rows object
    local rows = assert(res:get_rows())
    assert.match(rows, '^postgres%.rows: ', false)

    -- test that close associated result
    local ok, err, timeout = rows:close()
    assert.is_true(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)
    assert.match(rows.complete, '^postgres%.message%.command_complete: ', false)
end

function testcase.next()
    local c = assert(new_connection())
    local res = assert(c:query([[
        SELECT 1, 10
    ]]))
    local rows = assert(res:get_rows())

    -- test that return true if the first row exists
    assert.is_true(rows:next())
    -- test that return false if no more row exists
    assert.is_false(rows:next())
end

function testcase.max_rows()
    local c = assert(new_connection())
    local function read_all(rows)
        local list = {}
        while rows:next() do
            list[#list + 1] = select(2, rows:read())
        end
        return list
    end

    -- test that the number of rows is limited to max_rows
    for _, v in ipairs({
        {
            max_rows = 2,
            rows = {
                '1',
                '2',
            },
            suspended = true,
        },
        -- the server does not know whether there are more rows
        {
            max_rows = 3,
            rows = {
                '1',
                '2',
                '3',
            },
            suspended = true,
        },
        {
            max_rows = 4,
            rows = {
                '1',
                '2',
                '3',
            },
        },
        {
            max_rows = 0,
            rows = {
                '1',
                '2',
                '3',
            },
        },
    }) do
        for _, params in ipairs({
            {},
            {
                n = 3,
            },
        }) do
            local qry = 'SELECT generate_series(1, ' ..
                            (params.n and '${n}::int' or '3') .. ')'
            local res = assert(c:query(qry, params, v.max_rows))
            local rows = assert(res:get_rows())
            assert.equal(read_all(rows), v.rows)
            assert.is_nil(rows.error)
            if v.suspended then
                assert.is_nil(rows.complete)
                assert.match(rows.suspended,
                             '^postgres%.message%.portal_suspended: ', false)
            else
                assert.is_nil(rows.suspended)
                assert.equal(rows.complete.nrow, 3)
            end

            -- test that close returns true after all rows have been read
            local ok, err, timeout = rows:close()
            assert.is_true(ok)
            assert.is_nil(err)
            assert.is_nil(timeout)
        end
    end

    -- test that the rows can be closed before all rows are read
    local res = assert(c:query('SELECT generate_series(1, 3)', nil, 2))
    local rows = assert(res:get_rows())
    assert(rows:next())
    local ok, err, timeout = rows:close()
    assert.is_true(ok)
    assert.is_nil(err)
    assert.is_nil(timeout)
    assert.is_nil(rows.complete)
    assert.match(rows.suspended, '^postgres%.message%.portal_suspended: ', false)

    -- test that the connection can be used in the same transaction
    assert(c:query('BEGIN'))
    res = assert(c:query('SELECT generate_series(1, 3)', nil, 1))
    rows = assert(res:get_rows())
    assert.equal(read_all(rows), {
        '1',
    })
    res = assert(c:query('SELECT generate_series(1, 2)'))
    rows = assert(res:get_rows())
    assert.equal(read_all(rows), {
        '1',
        '2',
    })
    assert(rows.complete)
    assert(c:query('ROLLBACK'))
    assert(c:close())
end

function testcase.readat()
    local c = assert(new_connection())
    local res = assert(c:query([[
        SELECT 123 AS a, 456 AS b
    ]]))
    local rows = assert(res:get_rows())
    assert(rows:next())

    -- test that read specified column value
    for i, cmp in ipairs({
        {
            name = 'a',
            value = '123',
        },
        {
            name = 'b',
            value = '456',
        },
    }) do
        local field, v = rows:readat(i)
        assert.equal(field.name, cmp.name)
        assert.equal(v, cmp.value)
    end

    -- test that return nil if specified column not exists
    local field, v = rows:readat(3)
    assert.is_nil(field)
    assert.is_nil(v)
end

function testcase.read()
    local c = assert(new_connection())
    local res = assert(c:query([[
        SELECT 123 AS a, 456 AS b
    ]]))
    local rows = assert(res:get_rows())
    assert(rows:next())

    -- test that read each column value
    for _, cmp in ipairs({
        {
            name = 'a',
            value = '123',
        },
        {
            name = 'b',
            value = '456',
        },
    }) do
        local field, v = rows:read()
        assert.equal(field.name, cmp.name)
        assert.equal(v, cmp.value)
    end

    -- test that return nil if no more column exists
    local field, v = rows:read()
    assert.is_nil(field)
    assert.is_nil(v)
end

function testcase.scanat()
    local c = assert(new_connection())
    local res = assert(c:query([[
        SELECT 123::integer AS a, '1999-05-12'::date AS b
    ]]))
    local rows = assert(res:get_rows())
    assert(rows:next())

    -- test that scan specified column value and return the decoded value
    for i, cmp in ipairs({
        {
            name = 'a',
            value = 123,
        },
        {
            name = 'b',
            value = {
                year = 1999,
                month = 5,
                day = 12,
            },
        },
    }) do
        local field, v, err = rows:scanat(i)
        assert.is_nil(err)
        assert.equal(field.name, cmp.name)
        assert.equal(v, cmp.value)
    end

    -- test that return nil if specified column not exists
    local field, v, err = rows:scanat(3)
    assert.is_nil(v)
    assert.is_nil(err)
    assert.is_nil(field)
end

function testcase.scan()
    local c = assert(new_connection())
    local res = assert(c:query([[
        SELECT 123::integer AS a, '1999-05-12'::date AS b
    ]]))
    local rows = assert(res:get_rows())
    assert(rows:next())

    -- test that scan each column value and return the decoded value
    for _, cmp in ipairs({
        {
            name = 'a',
            value = 123,
        },
        {
            name = 'b',
            value = {
                year = 1999,
                month = 5,
                day = 12,
            },
        },
    }) do
        local field, v, err = rows:scan()
        assert.is_nil(err)
        assert.equal(field.name, cmp.name)
        assert.equal(v, cmp.value)
    end

    -- test that return nil if specified column not exists
    local field, v, err = rows:scan()
    assert.is_nil(v)
    assert.is_nil(err)
    assert.is_nil(field)
end
