--
-- Copyright (C) 2022 Masatoshi Fukunaga
--
-- Permission is hereby granted, free of charge, to any person obtaining a copy
-- of this software and associated documentation files (the "Software"), to deal
-- in the Software without restriction, including without limitation the rights
-- to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
-- copies of the Software, and to permit persons to whom the Software is
-- furnished to do so, subject to the following conditions:
--
-- The above copyright notice and this permission notice shall be included in
-- all copies or substantial portions of the Software.
--
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
-- IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
-- FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.  IN NO EVENT SHALL THE
-- AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
-- LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
-- OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
-- THE SOFTWARE.
--
--- assign to local
local sub = string.sub
local gsub = string.gsub
local strformat = string.format
local mathtype = math.type or function()
    -- there is no integer type before Lua 5.3
end
local concat = table.concat
local sort = table.sort
local pcall = pcall
local type = type
local tostring = tostring
local tonumber = tonumber
local format = require('print').format
local errorf = require('error').format
local unpack = require('unpack')
local new_inet_client = require('net.stream.inet').client.new
local parse_conninfo = require('postgres.conninfo')
local new_canceler = require('postgres.canceler').new
local encode_message = require('postgres.message').encode
local encode_startup_message = encode_message.startup_message
local encode_terminate = encode_message.terminate
local encode_flush = encode_message.flush
local encode_password_message = encode_message.password_message
local encode_sasl_initial_response = encode_message.sasl_initial_response
local encode_sasl_response = encode_message.sasl_response
local encode_query = encode_message.query
local encode_parse = encode_message.parse
local encode_bind = encode_message.bind
local encode_describe = encode_message.describe
local encode_execute = encode_message.execute
local encode_sync = encode_message.sync
local decode_message = require('postgres.message').decode
local new_scram = require('postgres.scram').new
local md5pswd = require('postgres.md5pswd')

--- constants
local INF_POS = math.huge
local INF_NEG = -math.huge

--- is_finite
--- @param v any
--- @return boolean ok
local function is_finite(v)
    return type(v) == 'number' and (v < INF_POS and v > INF_NEG)
end

--- noticefn
--- @param msg postgres.message.error_response
local function DEFAULT_NOTICEFN(msg)
    return print('[%s] %s', msg.severity, msg.message)
end

--- @class postgres.connection
--- @field private sock net.Socket
--- @field private conninfo string url encoded connection info string
--- @field private uri table<string, string> connection uri table
--- @field private noticefn fun(postgres.message.error_response)
--- @field private notificationfn? fun(postgres.message.notification_response)
--- @field private tracefn? fun(from:string, msg:string)
--- @field private parameter_statuses table<string, string>
--- @field private ready_for_query_status string
--- @field private backend_key_data postgres.message.backend_key_data
--- @field private error_response postgres.message.error_response
--- @field private buf string
--- @field private ready_for_query postgres.message.ready_for_query?
--- @field private is_extended_query boolean? true until the ReadyForQuery message for the extended query is received
local Connection = {}

--- init
--- @param conninfo? string
--- @return postgres.connection?
--- @return any err
--- @return boolean? timeout
function Connection:init(conninfo)
    assert(conninfo == nil or type(conninfo) == 'string',
           'conninfo must be string or nil')

    -- parse connection info string
    local uri, err
    uri, err, conninfo = parse_conninfo(conninfo or '')
    if not uri then
        return nil, err
    end

    -- connect to server
    local host = uri.params.hostaddr or uri.host
    local sock, timeout
    sock, err, timeout = new_inet_client(host, uri.port, {
        deadline = uri.params.connect_timeout,
    })
    if not sock then
        return nil, err, timeout
    end

    self.sock = sock
    self.conninfo = conninfo
    self.uri = uri
    self.noticefn = DEFAULT_NOTICEFN
    self.parameter_statuses = {}
    self.backend_key_data = {}
    self.buf = ''

    -- send startup message
    local ok
    ok, err, timeout = self:startup()
    if not ok then
        self:close(true)
        return nil, err, timeout
    end

    -- wait for ReadyForQuery message
    while true do
        local msg
        msg, err, timeout = self:recv()
        if not msg then
            return nil, err, timeout
        elseif msg.type == 'ErrorResponse' then
            self:close(true)
            return nil, errorf('[%s] %s', msg.severity, msg.message)
        elseif msg.type == 'BackendKeyData' then
            -- update backend_key_data
            self.backend_key_data = msg
        elseif msg.type == 'ReadyForQuery' then
            return self
        else
            self:close(true)
            return nil, errorf('BackendKeyData|ReadyForQuery expected, got %q',
                               msg.type)
        end
    end
end

--- set_recv_timeout
--- @param sec number
--- @return boolean ok
--- @return any err
function Connection:set_recv_timeout(sec)
    assert(type(sec) == 'number' and sec >= 0, 'sec must be a unsigned number')

    if not self.sock then
        return false, errorf('connection is closed')
    end

    local _, err = self.sock:rcvtimeo(sec)
    return err == nil, err
end

--- set_send_timeout
--- @param sec number
--- @return boolean ok
--- @return any err
function Connection:set_send_timeout(sec)
    assert(type(sec) == 'number' and sec >= 0, 'sec must be a unsigned number')

    if not self.sock then
        return false, errorf('connection is closed')
    end

    local _, err = self.sock:sndtimeo(sec)
    return err == nil, err
end

--- startup
--- @private
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:startup()
    -- startup message
    -- the possible responses are;
    --  * AuthenticationOk
    --  * AuthenticationCleartextPassword
    --  * AuthenticationMD5Password
    --  * AuthenticationSCMCredential
    --  * AuthenticationGSS
    --  * AuthenticationSSPI
    --  * AuthenticationGSSContinue
    --  * AuthenticationSASL
    --  * AuthenticationSASLContinue
    --  * AuthenticationSASLFinal
    --  * NegotiateProtocolVersion
    --  * ErrorResponse
    local ok, err, timeout = self:send(encode_startup_message({
        user = self.uri.user,
        database = self.uri.dbname,
        application_name = self.uri.params.application_name,
        client_encoding = self.uri.params.client_encoding,
        datestyle = self.uri.params.datestyle,
        timezone = self.uri.params.timezone,
        geqo = self.uri.params.geqo,
    }))
    if not ok then
        return false, err, timeout
    end

    -- authentication
    while true do
        local msg
        msg, err, timeout = self:recv()
        if not msg then
            return false, err, timeout
        end

        if msg.type == 'ErrorResponse' then
            self.error_response = msg
            return false, errorf('[%s] %s', msg.severity, msg.message)
        elseif msg.type ~= 'NegotiateProtocolVersion' then
            if msg.type == 'AuthenticationOk' then
                return true
            end

            -- authentication required
            if msg.type == 'AuthenticationCleartextPassword' then
                return self:authentication_cleartext_password()
            elseif msg.type == 'AuthenticationMD5Password' then
                return self:authentication_md5_password(msg.salt)
            elseif msg.type == 'AuthenticationSASL' then
                return self:authentication_sasl(msg.mechanisms)
            end

            return false,
                   errorf('unsuppported authentication type: %q', msg.type)
        end
        -- ignore NegotiateProtocolVersion message
    end
end

--- authentication_cleartext_password sends a cleartext password message
--- @private
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:authentication_cleartext_password()
    -- password message
    -- the possible responses are;
    --  * AuthenticationOk
    --  * ErrorResponse
    local msg, err, timeout = self:password_message(self.uri.password)

    if not msg then
        return false, err, timeout
    elseif msg.type == 'ErrorResponse' then
        self.error_response = msg
        return false, errorf('[%s] %s', msg.severity, msg.message)
    elseif msg.type ~= 'AuthenticationOk' then
        return false, errorf('AuthenticationOk|ErrorResponse expected, got %q',
                             msg.type)
    end

    return true
end

--- authentication_md_password sends a md5 password message
--- @private
--- @param salt string
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:authentication_md5_password(salt)
    -- password message
    -- the possible responses are;
    --  * AuthenticationOk
    --  * ErrorResponse
    local password = md5pswd(self.uri.password, self.uri.user, salt)
    local msg, err, timeout = self:password_message('md5' .. password)
    if not msg then
        return false, err, timeout
    elseif msg.type == 'ErrorResponse' then
        self.error_response = msg
        return false, errorf('[%s] %s', msg.severity, msg.message)
    elseif msg.type ~= 'AuthenticationOk' then
        return false, errorf('AuthenticationOk|ErrorResponse expected, got %q',
                             msg.type)
    end

    return true
end

--- authentication_sasl sends a SASLInitialResponse message
--- @private
--- @param mechanisms string[]
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:authentication_sasl(mechanisms)
    for _, name in ipairs(mechanisms) do
        if name == 'SCRAM-SHA-256' then
            local scram = new_scram(self.uri.user, self.uri.password)
            local server_message
            for _, step in ipairs({
                'SASLInitialResponse',
                'AuthenticationSASLContinue',
                'SASLResponse',
                'AuthenticationSASLFinal',
                'VerifyServerSignature',
                'AuthenticationOk',
            }) do
                local send_msg, recv_msg_type

                if step == 'SASLInitialResponse' then
                    -- send SASLInitialResponse message with SCRAM-SHA-256
                    send_msg = encode_sasl_initial_response(name,
                                                            scram:client_first_message())
                elseif step == 'AuthenticationSASLContinue' then
                    -- recv AuthenticationSASLContinue message
                    recv_msg_type = step
                elseif step == 'SASLResponse' then
                    -- send SASLResponse message with client-final-message
                    local message, err =
                        scram:client_final_message(server_message)
                    if not message then
                        return false, err
                    end
                    send_msg = encode_sasl_response(message)
                elseif step == 'AuthenticationSASLFinal' then
                    -- recv AuthenticationSASLFinal message
                    recv_msg_type = step
                elseif step == 'VerifyServerSignature' then
                    local ok, err =
                        scram:verify_server_signature(server_message)
                    if not ok then
                        return false, errorf('invalid server signature', err)
                    end
                elseif step == 'AuthenticationOk' then
                    -- recv AuthenticationOk message
                    recv_msg_type = step
                end

                if send_msg then
                    local ok, err, timeout = self:send(send_msg)
                    if not ok then
                        return false, err, timeout
                    end
                end

                if recv_msg_type then
                    local msg, err, timeout = self:recv()
                    if not msg then
                        return false, err, timeout
                    elseif msg.type == 'ErrorResponse' then
                        self.error_response = msg
                        return false,
                               errorf('[%s] %s', msg.severity, msg.message)
                    elseif msg.type ~= recv_msg_type then
                        return false, errorf(
                                   recv_msg_type ..
                                       '|ErrorResponse expected, got %q',
                                   msg.type)
                    end
                    server_message = msg.data
                end
            end
            return true
        end
    end

    return false,
           errorf('unsupported SASL mechanism: %q', concat(mechanisms, ', '))
end

--- password_message sends a postgres.message.password_message message
--- @private
--- @param pswd string
--- @return postgres.message? msg
--- @return any err
--- @return boolean? timeout
function Connection:password_message(pswd)
    assert(type(pswd) == 'string', 'pswd must be string')
    local ok, err, timeout = self:send(encode_password_message(pswd))
    if not ok then
        return nil, err, timeout
    end

    return self:recv()
end

--- send sends a message to the connection.
--- if it times out after a part of the message has been sent, the connection is
--- closed because the rest of the message cannot be sent later.
--- @param s string
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:send(s)
    if not self.sock then
        return false, errorf('connection is closed')
    end

    local len, err, timeout = self.sock:send(s)
    -- the send succeeded only if it reports neither an error nor a timeout;
    -- a timeout means that only part of s was sent. net before 0.42.0 returns
    -- no values when the peer has closed.
    if not len or err or timeout then
        if timeout and len ~= 0 then
            -- the server keeps waiting for the rest of the message, and takes
            -- the next message as a part of it
            self.ready_for_query = nil
            self:close(true)
        end
        return false, err, timeout
    end
    self.ready_for_query = nil

    if self.tracefn then
        self.tracefn('client', s)
    end
    return true
end

--- recv retrieves a message from the connection.
--- if the following message types are received;
---   * ParameterStatus: update runtime parameters
---   * NoticeResponse: update notice field
---   * NotificationResponse: pass it to the notification receiver
---   * ReadyForQuery: update status and ready field
---
--- if a message type is other than the above message types
--- except ReadyForQuery, return the message
---
--- the server commits an extended query after sending a CommandComplete message,
--- so an ErrorResponse message may follow it. in this case, the ErrorResponse
--- message is returned instead of the CommandComplete message.
--- @return postgres.message? msg
--- @return any err
--- @return boolean? timeout
function Connection:recv()
    if not self.sock then
        return nil, errorf('connection is closed')
    end

    -- CommandComplete message of the extended query and its data. it is held
    -- until the type of the following message is known
    local complete
    local complete_data = ''
    while not self.ready_for_query do
        local msg, err, again, required = decode_message(self.buf)
        if again then
            -- receive the required number of bytes. the chunks are joined only
            -- once, because joining them one by one copies a large message
            -- again for every chunk received.
            local len = #self.buf
            local chunks = {
                self.buf,
            }
            repeat
                local s, timeout
                s, err, timeout = self.sock:recv()
                if not s then
                    -- keep the received data to resume after a timeout
                    self.buf = complete_data .. concat(chunks)
                    return nil, err, timeout
                end
                chunks[#chunks + 1] = s
                len = len + #s
            until len >= required
            self.buf = concat(chunks)
        elseif not msg then
            self.buf = complete_data .. self.buf
            return nil, err
        elseif complete and msg.type == 'ReadyForQuery' then
            -- the extended query succeeded, because an ErrorResponse message
            -- precedes this message if it fails. this message is left in the
            -- buffer to be returned by the next call
            return complete
        else
            -- consume bufferered data
            local data = sub(self.buf, 1, msg.consumed)
            self.buf = sub(self.buf, msg.consumed + 1)
            msg.consumed = nil

            if self.tracefn then
                self.tracefn('server', data)
            end

            if msg.type == 'ParameterStatus' then
                -- update parameter status
                self.parameter_statuses[msg.name] = msg.value
            elseif msg.type == 'NoticeResponse' then
                self.noticefn(msg)
            elseif msg.type == 'NotificationResponse' then
                -- a notification is not a response to the query, and is
                -- discarded if the receiver is not set
                if self.notificationfn then
                    self.notificationfn(msg)
                end
            elseif msg.type == 'CommandComplete' and self.is_extended_query then
                msg.conn = self
                complete = msg
                complete_data = data
            else
                if msg.type == 'ReadyForQuery' then
                    self.ready_for_query = msg
                    self.is_extended_query = nil
                end
                msg.conn = self
                return msg
            end
            -- continue to next message
        end
    end
end

--- close
--- @param force? boolean
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:close(force)
    assert(force == nil or type(force) == 'boolean',
           'force must be boolean or nil')
    if not self.sock then
        return true
    end

    local ok, err, timeout
    if not force then
        ok, err, timeout = self:send(encode_terminate())
    end

    -- close socket even if sending terminate message failed, unless the send
    -- method has closed it
    if self.sock then
        self.sock:close()
        self.sock = nil
    end
    if not force and not ok then
        -- failed to send terminate message
        return false, err, timeout
    end
    return true
end

--- is_connected
--- @return boolean connected
function Connection:is_connected()
    return self.sock ~= nil
end

--- get_conninfo
--- @return string conninfo
function Connection:get_conninfo()
    return self.conninfo
end

--- get_cancel
--- @return postgres.canceler cancel
--- @return any err
function Connection:get_cancel()
    return new_canceler(self.conninfo, self.backend_key_data.pid,
                        self.backend_key_data.key)
end

--- status
--- @return string?
---| 'idle'
---| 'transaction'
---| 'failed_transaction'
function Connection:status()
    if self.sock and self.ready_for_query then
        return self.ready_for_query.status
    end
end

--- parameter_status
--- @param param_name string
--- @return string? status
function Connection:parameter_status(param_name)
    return self.parameter_statuses[param_name]
end

--- server_version
--- @return string? version
function Connection:server_version()
    return self:parameter_status('server_version')
end

--- client_encoding
--- @return string encoding
function Connection:client_encoding()
    return self:parameter_status('client_encoding')
end

--- error_message
--- @return postgres.message.error_response? msg
function Connection:error_message()
    return self.error_response
end

--- backend_pid
--- @return integer pid
function Connection:backend_pid()
    return self.backend_key_data.pid
end

--- set_notice_receiver
--- @param noticefn function
function Connection:set_notice_receiver(noticefn)
    if noticefn == nil then
        noticefn = DEFAULT_NOTICEFN
    elseif type(noticefn) ~= 'function' then
        error('noticefn must be function')
    end
    self.noticefn = noticefn
end

--- set_notification_receiver
--- @param notificationfn? fun(msg:postgres.message.notification_response)
function Connection:set_notification_receiver(notificationfn)
    assert(notificationfn == nil or type(notificationfn) == 'function',
           'notificationfn must be function or nil')
    self.notificationfn = notificationfn
end

--- trace
--- @param tracefn? fun(from:string, msg:string)
--- @return function oldfn
function Connection:trace(tracefn)
    assert(tracefn == nil or type(tracefn) == 'function',
           'tracefn must be function or nil')
    local oldfn = self.tracefn
    self.tracefn = tracefn
    return oldfn
end

--- flush sends a postgres.message.flush message
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:flush()
    local ready_for_query = self.ready_for_query
    local ok, err, timeout = self:send(encode_flush())
    if not ok then
        return false, err, timeout
    end
    -- the server does not respond to a flush message, so the connection remains
    -- in the same state
    self.ready_for_query = ready_for_query
    return true
end

--- number2str converts a number to a string that represents the same value
--- @param val number
--- @return string str
local function number2str(val)
    if val ~= val then
        -- tostring may return '-nan', which is not a valid numeric value
        return 'nan'
    elseif mathtype(val) ~= 'integer' and val % 1 == 0 and val >= -2 ^ 63 and
        val < 2 ^ 63 then
        -- an integer type of the server does not accept a fraction or an
        -- exponent, so use all digits if the value is in the range of bigint
        return strformat('%.0f', val)
    end

    -- tostring rounds a floating point number to 14 significant digits, so use
    -- more digits only if the value is changed. 17 digits are always enough.
    local str = tostring(val)
    local prec = 15
    while tonumber(str) ~= val and prec <= 17 do
        str = strformat('%.' .. prec .. 'g', val)
        prec = prec + 1
    end
    return str
end

--- stringify
--- @param val any
--- @return any val
--- @return string type
local function stringify(val)
    local typ = type(val)
    if typ == 'string' then
        return val, typ
    elseif typ == 'nil' then
        return 'NULL', typ
    elseif typ == 'boolean' then
        return val and 'TRUE' or 'FALSE', typ
    elseif typ == 'number' then
        return number2str(val), typ
    elseif typ == 'table' then
        return val, typ
    end
    return nil, typ
end

--- compare_keys sorts numbers in ascending order, and puts others after them
--- @param a any
--- @param b any
--- @return boolean ok
local function compare_keys(a, b)
    if type(a) ~= 'number' then
        return false
    end
    return type(b) ~= 'number' or a < b
end

--- list_values returns the values of a table sorted by their indices
--- @param tbl table
--- @return any[] values
local function list_values(tbl)
    local values = {}
    for k in pairs(tbl) do
        values[#values + 1] = k
    end
    sort(values, compare_keys)
    for i = 1, #values do
        values[i] = tbl[values[i]]
    end
    return values
end

--- replace_named_params
--- @param query string
--- @param params table<string, any>
--- @return string? query
--- @return any err
--- @return table? params
function Connection:replace_named_params(query, params)
    assert(type(query) == 'string', 'query must be string')
    assert(type(params) == 'table', 'params must be table')

    local newparams = {
        unpack(params),
    }
    local param_ids = {}
    local ok, res = pcall(gsub, query, '%${([^}]+)}', function(name)
        if param_ids[name] then
            return param_ids[name]
        end

        -- convert to positional parameters
        local val, typ = stringify(params[name])

        if not val then
            error(format('invalid parameter %q: data type %q is not supported',
                         name, typ))
        elseif typ ~= 'table' then
            -- add positional parameter
            newparams[#newparams + 1] = val
            param_ids[name] = '$' .. #newparams
            return param_ids[name]
        end

        -- convert table to array
        local stack = {}
        local ctx = {
            ids = {},
            values = list_values(val),
            idx = 1,
        }
        val = ctx.values[1]
        -- a value can be false
        while val ~= nil do
            val, typ = stringify(val)
            if not val then
                error(format(
                          'invalid parameter %q: data type %q is not supported',
                          name, typ))
            elseif typ ~= 'table' then
                -- convert to positional parameters
                newparams[#newparams + 1] = val
                ctx.ids[#ctx.ids + 1] = '$' .. #newparams
            else
                stack[#stack + 1] = ctx
                ctx = {
                    ids = {},
                    values = list_values(val),
                    idx = 0,
                }
            end

            ctx.idx = ctx.idx + 1
            val = ctx.values[ctx.idx]
            if val == nil then
                while #stack > 0 do
                    local child = ctx
                    ctx, stack[#stack] = stack[#stack], nil
                    ctx.ids[#ctx.ids + 1] =
                        '{' .. concat(child.ids, ', ') .. '}'
                    ctx.idx = ctx.idx + 1
                    val = ctx.values[ctx.idx]
                    if val ~= nil then
                        break
                    end
                end
            end
        end

        param_ids[name] = concat(ctx.ids, ', ')
        return param_ids[name]
    end)

    if not ok then
        return nil, res
    end

    return res, nil, newparams
end

--- ping sends a empty query message
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:ping()
    local msg, err, timeout = self:simple_query('')
    if not msg then
        return false, err, timeout
    elseif msg.type ~= 'EmptyQueryResponse' then
        return false, errorf('EmptyQueryResponse expected, got %q', msg.type)
    end

    -- check that the connection is ready for query
    msg, err, timeout = self:next()
    if not msg then
        return false, err, timeout
    elseif msg.type ~= 'ReadyForQuery' then
        return false, errorf('ReadyForQuery expected, got %q', msg.type)
    end

    return true
end

--- wait_ready keep receiving messages until a ReadyForQuery message is received.
--- the messages before it are discarded, but an ErrorResponse message can be
--- retrieved with the error_message method.
--- @return boolean ok
--- @return any err
--- @return boolean? timeout
function Connection:wait_ready()
    while not self.ready_for_query do
        local msg, err, timeout = self:recv()
        if not msg then
            return false, err, timeout
        elseif msg.type == 'ErrorResponse' then
            self.error_response = msg
        end
    end
    return true
end

--- query
--- @param query string
--- @param params table<string, any>?
--- @param max_rows integer?
--- @return postgres.message? msg
--- @return any err
--- @return boolean? timeout
function Connection:query(query, params, max_rows)
    assert(type(query) == 'string', 'query must be string')
    assert(params == nil or type(params) == 'table',
           'params must be table or nil')
    assert(max_rows == nil or is_finite(max_rows),
           'max_rows must be integer or nil')

    if not self.sock then
        return nil, errorf('connection is closed')
    end

    if params == nil then
        params = {}
    end

    if max_rows == nil then
        max_rows = 0
    end

    local parsed_query, err, values = self:replace_named_params(query, params)
    if not parsed_query then
        return nil, err
    end

    if #values == 0 and max_rows == 0 then
        return self:simple_query(parsed_query)
    end
    return self:extended_query(parsed_query, values, max_rows)
end

--- simple_query
--- @private
--- @param query string
--- @return postgres.message? msg
--- @return any err
--- @return boolean? timeout
function Connection:simple_query(query)
    local ok, err, timeout = self:wait_ready()
    if not ok then
        if err then
            err = errorf('connection is not ready', err)
        end
        return nil, err, timeout
    end

    -- The possible response messages from the backend are:
    --  * CommandComplete
    --  * CopyInResponse
    --  * CopyOutResponse
    --  * RowDescription
    --  * DataRow
    --  * EmptyQueryResponse
    --  * ErrorResponse
    --  * NoticeResponse
    --  * ReadyForQuery
    ok, err, timeout = self:send(encode_query(query))
    if not ok then
        return nil, err, timeout
    end
    return self:next()
end

--- extended_query
--- @private
--- @param query string
--- @param values string[]
--- @param max_rows integer?
--- @return postgres.message? res
--- @return any err
--- @return boolean? timeout
function Connection:extended_query(query, values, max_rows)
    local ok, err, timeout = self:wait_ready()
    if not ok then
        if err then
            err = errorf('connection is not ready', err)
        end
        return nil, err, timeout
    end

    ok, err, timeout = self:send(concat({
        -- prepare query
        -- the possible responses are:
        --  * ParseComplete
        --  * ErrorResponse
        encode_parse('', query), -- unnamed statement

        -- bind parameters to the prepared query
        -- the possible responses are:
        --  * BindComplete
        --  * ErrorResponse
        encode_bind('', '', values), -- unnamed portal and statement

        -- describe portal
        -- the possible responses are:
        --  * RowDescription
        --  * NoData
        --  * ErrorResponse
        encode_describe('portal', ''), -- unnamed portal

        -- execute portal
        -- the possible responses are:
        --  * CommandComplete
        --  * CopyInResponse
        --  * CopyOutResponse
        --  * DataRow
        --  * EmptyQueryResponse
        --  * ErrorResponse
        --  * NoticeResponse
        --  * PortalSuspended (if max_rows is reached)
        encode_execute('', max_rows), -- unnamed portal

        -- sync
        -- the possible responses are:
        --  * ReadyForQuery
        --  * ErrorResponse
        encode_sync(),
    }))
    if not ok then
        return nil, err, timeout
    end
    self.is_extended_query = true

    -- wait for ParseComplete and BindComplete messages
    local target = 'ParseComplete'
    local msg
    while true do
        msg, err, timeout = self:recv()
        if not msg then
            return nil, err, timeout
        elseif msg.type == 'ErrorResponse' then
            self.error_response = msg
            return msg
        elseif msg.type ~= target then
            return nil, errorf(
                       target .. '|ErrorResponse expects, got %q response',
                       msg.type)
        elseif target == 'ParseComplete' then
            target = 'BindComplete'
        elseif target == 'BindComplete' then
            break
        end
    end

    -- wait for RowDescription or NoData message
    msg, err, timeout = self:recv()
    if not msg then
        return nil, err, timeout
    elseif msg.type == 'ErrorResponse' then
        self.error_response = msg
        -- return error message
        return msg
    elseif msg.type == 'RowDescription' then
        return msg
    elseif msg.type == 'NoData' then
        return self:next()
    else
        return nil, errorf(
                   'RowDescription|NoData|ErrorResponse expects, got %q response',
                   msg.type)
    end
end

--- next retrieves a next message from the connection.
--- if you sent a query message, you must retrieve a response message from the
--- server until it returns a ReadyForQuery message.
--- this method will return the message except the following message types:
---  * DataRow
---  * CloseComplete
---  * NoticeResponse
--- @return postgres.message? msg
--- @return any err
--- @return boolean? timeout
function Connection:next()
    --
    -- the possible responses are:
    --  * CommandComplete
    --  * CopyInResponse
    --  * CopyOutResponse
    --  * RowDescription
    --  * DataRow
    --  * EmptyQueryResponse
    --  * ErrorResponse
    --  * ReadyForQuery
    --  * NoticeResponse
    --
    -- it returns result if the message type is not the following:
    --  * DataRow
    --  * CloseComplete
    --  * NoticeResponse
    --
    while true do
        local msg, err, timeout = self:recv()
        if not msg then
            return nil, err, timeout
        elseif msg.type == 'ReadyForQuery' then
            return msg
        elseif msg.type == 'ErrorResponse' then
            self.error_response = msg
            return msg
        elseif msg.type ~= 'DataRow' and msg.type ~= 'CloseComplete' then
            return msg
        end
        -- ignore DataRow and CloseComplete messages
    end
end

return {
    new = require('metamodule').new(Connection),
}
