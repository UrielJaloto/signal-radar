local current = redis.call('GET', KEYS[1])
if not current then
  redis.call('SET', KEYS[1], 'lease:' .. ARGV[1], 'PX', ARGV[2])
  return {'claimed', ARGV[1]}
end
if string.sub(current, 1, 6) == 'lease:' then
  return {'busy', ''}
end
return {'cached', current}
