-- The ai-gateway repository embeds a byte-for-byte copy (plugins/billingreservation/wallet-ops.lua) and runs
-- RESERVE and RELEASE from it. Copy every change of this file there.
--
-- Single-wallet operations on the live balances of one tenant (see apply-rating-batch.lua for the
-- key layout). Used by every writer other than rating: top-ups, drawdowns and adjustments (ADJUST),
-- and the wallet hold lifecycle (RESERVE, RELEASE, EXTEND, EXPIRE_DUE). Amounts are micro-units as
-- decimal strings.
--
-- KEYS[1] seeded marker; ARGV: 1 prefix, 2 now (ms), 3 operation, 4 JSON arguments,
-- 5 id grace seconds: how long the hid: index of a hold outlives the hold's expiry,
-- 6 expected seeded layout value ('1' when unbucketed, '<bucketCount>' when bucketed).
-- Returns JSON. Failures are {err = CODE}: NOT_SEEDED, WALLET_NOT_FOUND, INSUFFICIENT,
-- HOLD_NOT_FOUND, HOLD_CONFLICT, HOLD_NOT_ACTIVE, WALLET_MOVING (the wallet is being copied to another bucket, see
-- begin-wallet-move.lua: resolve its bucket again and retry).
--
-- ADJUST      {w, d, g}                add signed d to the balance, which may go negative; g = 1 refuses to take it
--                                      below zero (used when unused credit expires, never for a usage debit)
--             -> {o, c, av, s}         opening, closing, available, wallet sequence
-- RESERVE     {w, a, r, m, ov, exp, id}  hold m on wallet w for account a and request r
--             -> {h = hold, rp = 1 when an identical ACTIVE hold already existed}
--             A RELEASED or EXPIRED hold no longer owns the request; a captured one does (hc: tombstone).
-- RELEASE     {id, why}                why is RELEASE or EXPIRE; frees the reservation of an ACTIVE hold
--             -> {h = hold, noop = 1 when the hold was already over; its st says how it ended}
-- EXTEND      {id, exp}                move the expiry of an ACTIVE, unexpired hold later
-- EXPIRE_DUE  {limit}                  expire up to limit overdue holds -> {holds = [...]}
-- A hold object is {id, w, a, r, m, ov, st, exp, cat, cap}; cap is the captured amount of a CAPTURED hold.
--
-- Redis is the only place holds live. A hold that is over keeps its hash and id for FINISHED_HOLD_SECONDS (a captured
-- one for the dedup TTL, see apply-rating-batch.lua), so repeating a release or reading the hold still works.

local prefix = ARGV[1]
local now = tonumber(ARGV[2])
local op = ARGV[3]
local args = cjson.decode(ARGV[4])
local idGrace = tonumber(ARGV[5])
local expectedLayout = ARGV[6]
local FINISHED_HOLD_SECONDS = 600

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

local function isMoving(id)
  return redis.call('EXISTS', walletKey(id)) == 0 and redis.call('EXISTS', prefix .. 'wm:' .. id) == 1
end

local function holdKey(walletId, requestId) return prefix .. 'h:' .. walletId .. ':' .. requestId end

local function holdObject(key)
  local v = redis.call('HMGET', key, 'id', 'wal', 'acct', 'req', 'amt', 'over', 'st', 'exp', 'cat', 'cap')
  if not v[1] then return nil end
  return { id = v[1], w = v[2], a = v[3], r = v[4], m = v[5], ov = (v[6] == '1'), st = v[7],
           exp = v[8], cat = v[9], cap = v[10] or nil }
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

local function endHold(key, hold, ref, status)
  local walletId = hold.w
  local v = redis.call('HMGET', walletKey(walletId), 'bal', 'res')
  setBalances(walletId, num(v[1]), math.max(0, num(v[2]) - num(hold.m)))
  redis.call('HSET', key, 'st', status)
  redis.call('EXPIRE', key, FINISHED_HOLD_SECONDS)
  redis.call('EXPIRE', prefix .. 'hid:' .. hold.id, FINISHED_HOLD_SECONDS)
  redis.call('ZREM', prefix .. 'hx', ref)
  hold.st = status
end

if op == 'ADJUST' then
  if isMoving(args.w) then return cjson.encode({ err = 'WALLET_MOVING', w = args.w }) end
  local v = redis.call('HMGET', walletKey(args.w), 'bal', 'res', 'sq')
  if not v[1] then return cjson.encode({ err = 'WALLET_NOT_FOUND' }) end
  local opening = num(v[1])
  local reserved = num(v[2])
  local delta = tonumber(args.d)
  local closing = opening + delta
  if delta < 0 and args.g == 1 and closing < 0 then
    return cjson.encode({ err = 'INSUFFICIENT' })
  end
  setBalances(args.w, closing, reserved)
  local sequence = math.max(num(v[3]) + 1, now * 1000)
  redis.call('HSET', walletKey(args.w), 'sq', fmt(sequence))
  return cjson.encode({ o = fmt(opening), c = fmt(closing), av = fmt(closing - reserved), s = fmt(sequence) })

elseif op == 'RESERVE' then
  if isMoving(args.w) then return cjson.encode({ err = 'WALLET_MOVING', w = args.w }) end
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
  if existing then
    -- A late release of the finished hold's id must not reach the new hold, which has the same key.
    redis.call('DEL', key, prefix .. 'hid:' .. existing.id)
  end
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
  if isMoving(hold.w) then return cjson.encode({ err = 'WALLET_MOVING', w = hold.w }) end
  endHold(key, hold, ref, (args.why == 'EXPIRE') and 'EXPIRED' or 'RELEASED')
  return cjson.encode({ h = hold })

elseif op == 'EXTEND' then
  local key, ref = holdByHoldId(args.id)
  local hold = key and holdObject(key) or nil
  if not hold then return cjson.encode({ err = 'HOLD_NOT_FOUND' }) end
  if hold.st ~= 'ACTIVE' or tonumber(hold.exp) <= now then
    return cjson.encode({ err = 'HOLD_NOT_ACTIVE' })
  end
  if isMoving(hold.w) then return cjson.encode({ err = 'WALLET_MOVING', w = hold.w }) end
  local expiry = math.max(tonumber(hold.exp), tonumber(args.exp))
  redis.call('HSET', key, 'exp', fmt(expiry))
  redis.call('ZADD', prefix .. 'hx', expiry, ref)
  redis.call('SET', prefix .. 'hid:' .. args.id, ref, 'EX', idIndexTtl(expiry))
  hold.exp = fmt(expiry)
  return cjson.encode({ h = hold })

elseif op == 'EXPIRE_DUE' then
  local limit = tonumber(args.limit)
  local expired = {}
  if limit <= 0 then
    return cjson.encode({ holds = expired })
  end
  local offset = 0
  local batchSize = math.max(limit, 100)
  local movingWallets = {}
  while #expired < limit do
    local due = redis.call('ZRANGEBYSCORE', prefix .. 'hx', '-inf', now, 'LIMIT', offset, batchSize)
    if #due == 0 then break end
    for _, ref in ipairs(due) do
      if #expired >= limit then break end
      local separator = string.find(ref, ':', 1, true)
      local walletId = string.sub(ref, 1, separator - 1)
      local moving = movingWallets[walletId]
      if moving == nil then
        moving = isMoving(walletId)
        movingWallets[walletId] = moving
      end
      if moving then
        -- Leave in hx for the bucket the wallet moves to, and step past it so other wallets still expire.
        offset = offset + 1
      else
        local key = holdKey(walletId, string.sub(ref, separator + 1))
        local hold = holdObject(key)
        if hold and hold.st == 'ACTIVE' then
          endHold(key, hold, ref, 'EXPIRED')
          expired[#expired + 1] = hold
        else
          redis.call('ZREM', prefix .. 'hx', ref)
        end
      end
    end
    if #due < batchSize then break end
  end
  return cjson.encode({ holds = expired })
end

return cjson.encode({ err = 'UNKNOWN_OPERATION' })
