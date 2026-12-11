
<?php

class RedisManager
{
    private static ?Redis $redis = null;

    public static function getRedis(): Redis
    {
        if (self::$redis !== null) {
            return self::$redis;
        }

        $config = require __DIR__ . '/config.php';

        $redisConfig = $config['redis'];

        $redis = new Redis();

        $redis->connect(
            $redisConfig['host'],
            $redisConfig['port'],
            $redisConfig['timeout']
        );

        if ($redisConfig['password'] !== '') {
            $redis->auth($redisConfig['password']);
        }

        $redis->select($redisConfig['database']);

        self::$redis = $redis;

        return self::$redis;
    }
}
