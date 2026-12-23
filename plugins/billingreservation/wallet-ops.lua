-- Copy of mpilotv2/backend/base/src/main/resources/lua/balance/wallet-ops.lua. Keep the two in sync:
-- the gateway and MPilot must run the same RESERVE / RELEASE contract against the live balance keys.
-- Single-wallet operations on the live balances of one tenant (see apply-rating-batch.lua for the
-- key layout). Used by every writer other than rating: top-ups, drawdowns and adjustments (ADJUST),
-- and the wallet hold lifecycle (RESERVE, RELEASE, EXTEND, EXPIRE_DUE). Amounts are micro-units as
-- decimal strings.
--
-- KEYS[1] seeded marker; ARGV: 1 prefix, 2 now (ms), 3 operation, 4 JSON arguments,
-- 5 id grace seconds: how long the hid: index of a hold outlives the hold's expiry,
-- 6 expected seeded layout value ('1' when unbucketed, '<bucketCount>' when bucketed).
-- Returns JSON. Failures are {err = CODE}: NOT_SEEDED, WALLET_NOT_FOUND, INSUFFICIENT,
-- HOLD_NOT_FOUND, HOLD_CONFLICT, HOLD_NOT_ACTIVE.
--
-- ADJUST      {w, d, g}                add signed d to the balance; g = 1 refuses to take the balance below zero,
--                                      g = 2 refuses to take the available balance (balance less reserved) below zero
--             -> {o, c, av, s}         opening, closing, available, wallet sequence
-- RESERVE     {w, a, r, m, ov, exp, id}  hold m on wallet w for account a and request r
--             -> {h = hold, rp = 1 when an identical ACTIVE hold already existed}
-- RELEASE     {id, why}                why is RELEASE or EXPIRE; frees the reservation of an ACTIVE hold
--             -> {h = hold, noop = 1 when the hold was not ACTIVE}
-- EXTEND      {id, exp}                move the expiry of an ACTIVE, unexpired hold later
-- EXPIRE_DUE  {limit}                  expire up to limit overdue holds -> {holds = [...]}
-- A hold object is {id, w, a, r, m, ov, st, exp, cat}.

local prefix = ARGV[1]
local now = tonumber(ARGV[2])
local op = ARGV[3]
local args = cjson.decode(ARGV[4])
local idGrace = tonumber(ARGV[5])
local expectedLayout = ARGV[6]

if redis.call('GET', prefix .. 'seeded') ~= expectedLayout then
  return cjson.encode({ err = 'NOT_SEEDED' })
end

local function num(v)
  if v == nil or v == false then return 0 end
  return tonumber(v) or 0
end

local function fmt(n)
  return string.format('%.0f', n)
end

local function walletKey(id) return prefix .. 'w:' .. id end

local function holdKey(walletId, requestId) return prefix .. 'h:' .. walletId .. ':' .. requestId end

local function holdObject(key)
  local v = redis.call('HMGET', key, 'id', 'wal', 'acct', 'req', 'amt', 'over', 'st', 'exp', 'cat')
  if not v[1] then return nil end
  return { id = v[1], w = v[2], a = v[3], r = v[4], m = v[5], ov = (v[6] == '1'), st = v[7],
           exp = v[8], cat = v[9] }
end

local function holdByHoldId(holdId)
  local ref = redis.call('GET', prefix .. 'hid:' .. holdId)
  if not ref then return nil, nil end
  local separator = string.find(ref, ':', 1, true)
  local walletId = string.sub(ref, 1, separator - 1)
  local requestId = string.sub(ref, separator + 1)
  return holdKey(walletId, requestId), ref
end

-- The hid: index must outlive its hold, which stays ACTIVE until its expiry (and until the expiry
-- job reaches it), so its TTL runs to the hold's expiry plus the grace period.
local function idIndexTtl(expiryMillis)
  local remainingSeconds = math.max(0, math.ceil((expiryMillis - now) / 1000))
  return remainingSeconds + idGrace
end

local function setBalances(walletId, bal, res)
  local wkey = walletKey(walletId)
  redis.call('HSET', wkey, 'bal', fmt(bal), 'res', fmt(res), 'avail', fmt(bal - res), 'lu', fmt(now))
  local firstDirty = redis.call('HGET', wkey, 'fd')
  if (not firstDirty) or tonumber(firstDirty) == 0 then
    redis.call('HSET', wkey, 'fd', fmt(now))
    redis.call('ZADD', prefix .. 'wd', 'NX', now, walletId)
  end
end

local function dropHold(key, hold, ref)
  local walletId = hold.w
  local v = redis.call('HMGET', walletKey(walletId), 'bal', 'res')
  setBalances(walletId, num(v[1]), num(v[2]) - num(hold.m))
  redis.call('DEL', key)
  redis.call('DEL', prefix .. 'hid:' .. hold.id)
  redis.call('ZREM', prefix .. 'hx', ref)
end

if op == 'ADJUST' then
  local v = redis.call('HMGET', walletKey(args.w), 'bal', 'res', 'sq')
  if not v[1] then return cjson.encode({ err = 'WALLET_NOT_FOUND' }) end
  local opening = num(v[1])
  local reserved = num(v[2])
  local delta = tonumber(args.d)
  local closing = opening + delta
  if delta < 0 and ((args.g == 1 and closing < 0) or (args.g == 2 and closing - reserved < 0)) then
    return cjson.encode({ err = 'INSUFFICIENT' })
  end
  setBalances(args.w, closing, reserved)
  local sequence = math.max(num(v[3]) + 1, now * 1000)
  redis.call('HSET', walletKey(args.w), 'sq', fmt(sequence))
  return cjson.encode({ o = fmt(opening), c = fmt(closing), av = fmt(closing - reserved), s = fmt(sequence) })

elseif op == 'RESERVE' then
  local key = holdKey(args.w, args.r)
  local existing = holdObject(key)
  local amount = tonumber(args.m)
  if existing and existing.st == 'ACTIVE' then
    if tonumber(existing.m) == amount and existing.ov == (args.ov == 1) and existing.a == args.a then
      return cjson.encode({ h = existing, rp = 1 })
    end
    return cjson.encode({ err = 'HOLD_CONFLICT' })
  end
  if redis.call('EXISTS', prefix .. 'hc:' .. args.w .. ':' .. args.r) == 1 then
    return cjson.encode({ err = 'HOLD_CONFLICT' })
  end
  local v = redis.call('HMGET', walletKey(args.w), 'bal', 'res', 'acct', 'elig')
  if not v[1] or v[4] ~= '1' or v[3] ~= args.a then
    return cjson.encode({ err = 'WALLET_NOT_FOUND' })
  end
  local balance = num(v[1])
  local reserved = num(v[2])
  if balance - reserved < amount then
    return cjson.encode({ err = 'INSUFFICIENT' })
  end
  setBalances(args.w, balance, reserved + amount)
  redis.call('HSET', key, 'id', args.id, 'wal', args.w, 'acct', args.a, 'req', args.r,
    'amt', fmt(amount), 'over', (args.ov == 1) and '1' or '0', 'st', 'ACTIVE',
    'exp', fmt(args.exp), 'cat', fmt(now))
  redis.call('ZADD', prefix .. 'hx', args.exp, args.w .. ':' .. args.r)
  redis.call('SET', prefix .. 'hid:' .. args.id, args.w .. ':' .. args.r, 'EX', idIndexTtl(tonumber(args.exp)))
  return cjson.encode({ h = holdObject(key) })

elseif op == 'RELEASE' then
  local key, ref = holdByHoldId(args.id)
  local hold = key and holdObject(key) or nil
  if not hold then return cjson.encode({ err = 'HOLD_NOT_FOUND' }) end
  if hold.st ~= 'ACTIVE' then return cjson.encode({ h = hold, noop = 1 }) end
  dropHold(key, hold, ref)
  hold.st = (args.why == 'EXPIRE') and 'EXPIRED' or 'RELEASED'
  return cjson.encode({ h = hold })

elseif op == 'EXTEND' then
  local key, ref = holdByHoldId(args.id)
  local hold = key and holdObject(key) or nil
  if not hold then return cjson.encode({ err = 'HOLD_NOT_FOUND' }) end
  if hold.st ~= 'ACTIVE' or tonumber(hold.exp) <= now then
    return cjson.encode({ err = 'HOLD_NOT_ACTIVE' })
  end
  local expiry = math.max(tonumber(hold.exp), tonumber(args.exp))
  redis.call('HSET', key, 'exp', fmt(expiry))
  redis.call('ZADD', prefix .. 'hx', expiry, ref)
  redis.call('SET', prefix .. 'hid:' .. args.id, ref, 'EX', idIndexTtl(expiry))
  hold.exp = fmt(expiry)
  return cjson.encode({ h = hold })

elseif op == 'EXPIRE_DUE' then
  local due = redis.call('ZRANGEBYSCORE', prefix .. 'hx', '-inf', now, 'LIMIT', 0, tonumber(args.limit))
  local expired = {}
  for _, ref in ipairs(due) do
    local separator = string.find(ref, ':', 1, true)
    local key = holdKey(string.sub(ref, 1, separator - 1), string.sub(ref, separator + 1))
    local hold = holdObject(key)
    if hold and hold.st == 'ACTIVE' then
      dropHold(key, hold, ref)
      hold.st = 'EXPIRED'
      expired[#expired + 1] = hold
    else
      redis.call('ZREM', prefix .. 'hx', ref)
    end
  end
  return cjson.encode({ holds = expired })
end

return cjson.encode({ err = 'UNKNOWN_OPERATION' })
