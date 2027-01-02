-- The ai-gateway repository embeds a byte-for-byte copy (plugins/billingreservation/budget-holds.lua) and runs
-- RESERVE and RELEASE from it. Copy every change of this file there.
--
-- Holds of a usage request on the budgets of one prefix (see apply-rating-batch.lua for the key layout). A hold
-- counts toward a hard limit from the moment the request is admitted until rating adds its real cost, so requests in
-- flight cannot pass a limit together. The rating scripts drop the hold in the same step that adds the cost.
--
-- Keys, all in the prefix's slot; amounts are micro-units as decimal strings:
--   P bh:<requestId>  hash  m amount held on each budget, b comma separated budget usage ids, o comma separated
--                     buckets that hold the rest of the request's holds, exp and cat (ms)
--   P bhx             zset  requestId, score = hold expiry ms
--   P b:<id> hld      sum of the holds on the budget
--
-- KEYS[1] seeded marker; ARGV: 1 prefix, 2 now (ms), 3 operation, 4 JSON arguments, 5 expected seeded layout value.
-- Returns JSON. Failures are {err = CODE}: NOT_SEEDED, EXCEEDED ({b, cur, hld, max} name the budget),
-- HOLD_NOT_FOUND.
--
-- RESERVE  {r, m, exp, b = [ids], o}  hold m on every listed budget, or on none when one hard limit would be passed.
--                                     Repeating it for the same request replaces the earlier hold. A budget that is
--                                     not in this prefix is left out. Overdue holds are dropped first.
--          -> {h = hold}
-- RELEASE  {rs = [requestIds]}        -> {hs = [holds that existed]}
-- EXTEND   {r, exp}                   move the expiry later, never earlier -> {h = hold}
-- FIND     {r}                        -> {h = hold}
-- A hold object is {r, m, b, o, exp, cat}.

local prefix = ARGV[1]
local now = tonumber(ARGV[2])
local op = ARGV[3]
local args = cjson.decode(ARGV[4])
local EXPIRE_LIMIT = 100

if redis.call('GET', prefix .. 'seeded') ~= ARGV[5] then
  return cjson.encode({ err = 'NOT_SEEDED' })
end

local function num(v)
  if v == nil or v == false then return 0 end
  return tonumber(v) or 0
end

local function fmt(n)
  return string.format('%.0f', n)
end

local expiryIndex = prefix .. 'bhx'

local function find(requestId)
  local v = redis.call('HMGET', prefix .. 'bh:' .. requestId, 'm', 'b', 'o', 'exp', 'cat')
  if not v[1] then return nil end
  return { r = requestId, m = v[1], b = v[2], o = v[3], exp = v[4], cat = v[5] }
end

local function drop(hold)
  for rowId in string.gmatch(hold.b, '[^,]+') do
    local key = prefix .. 'b:' .. rowId
    local held = redis.call('HGET', key, 'hld')
    if held then redis.call('HSET', key, 'hld', fmt(math.max(0, num(held) - num(hold.m)))) end
  end
  redis.call('DEL', prefix .. 'bh:' .. hold.r)
  redis.call('ZREM', expiryIndex, hold.r)
end

-- Drops a batch of overdue holds. Returns whether more may be left.
local function dropOverdue()
  local overdue = redis.call('ZRANGEBYSCORE', expiryIndex, '-inf', now, 'LIMIT', 0, EXPIRE_LIMIT)
  for _, requestId in ipairs(overdue) do
    local hold = find(requestId)
    if hold then drop(hold) else redis.call('ZREM', expiryIndex, requestId) end
  end
  return #overdue == EXPIRE_LIMIT
end

if op == 'RESERVE' then
  local amount = tonumber(args.m)
  local previous, rows

  -- Returns the failure of the first budget without room, or nil and fills rows.
  local function refusal()
    previous = find(args.r)
    rows = {}
    local previouslyHeld = {}
    if previous then
      for rowId in string.gmatch(previous.b, '[^,]+') do previouslyHeld[rowId] = num(previous.m) end
    end
    for _, rowId in ipairs(args.b) do
      local v = redis.call('HMGET', prefix .. 'b:' .. rowId, 'cur', 'max', 'soft', 'per', 'ps', 'hld')
      if v[1] then
        local current = num(v[1])
        local period = num(v[4])
        local periodStart = num(v[5])
        -- The usage of a finished period no longer counts; rating zeroes it with the next charge.
        if period > 0 and periodStart > 0 and (now - periodStart) >= period then current = 0 end
        local held = math.max(0, num(v[6]) - (previouslyHeld[rowId] or 0))
        if v[3] ~= '1' and current + held + amount > num(v[2]) then
          return { err = 'EXCEEDED', b = rowId, cur = fmt(current), hld = fmt(held), max = v[2] }
        end
        rows[#rows + 1] = rowId
      end
    end
    return nil
  end

  -- One batch per call keeps a reserve short; the rest is dropped only when it would cause a refusal.
  local moreOverdue = dropOverdue()
  local refused = refusal()
  while refused and moreOverdue do
    moreOverdue = dropOverdue()
    refused = refusal()
  end
  if refused then return cjson.encode(refused) end

  if previous then drop(previous) end
  for _, rowId in ipairs(rows) do
    local key = prefix .. 'b:' .. rowId
    redis.call('HSET', key, 'hld', fmt(num(redis.call('HGET', key, 'hld')) + amount))
  end
  local hold = { r = args.r, m = fmt(amount), b = table.concat(rows, ','), o = args.o or '',
                 exp = fmt(args.exp), cat = fmt(now) }
  redis.call('HSET', prefix .. 'bh:' .. args.r, 'm', hold.m, 'b', hold.b, 'o', hold.o, 'exp', hold.exp,
             'cat', hold.cat)
  redis.call('ZADD', expiryIndex, hold.exp, args.r)
  return cjson.encode({ h = hold })

elseif op == 'RELEASE' then
  local released = {}
  for _, requestId in ipairs(args.rs) do
    local hold = find(requestId)
    if hold then
      drop(hold)
      released[#released + 1] = hold
    end
  end
  return cjson.encode({ hs = released })

elseif op == 'EXTEND' or op == 'FIND' then
  local hold = find(args.r)
  if not hold or num(hold.exp) <= now then return cjson.encode({ err = 'HOLD_NOT_FOUND' }) end
  if op == 'EXTEND' and args.exp > num(hold.exp) then
    hold.exp = fmt(args.exp)
    redis.call('HSET', prefix .. 'bh:' .. args.r, 'exp', hold.exp)
    redis.call('ZADD', expiryIndex, hold.exp, args.r)
  end
  return cjson.encode({ h = hold })
end

return redis.error_reply('unknown budget hold operation ' .. tostring(op))
