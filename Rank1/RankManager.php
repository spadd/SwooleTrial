
<?php

require_once __DIR__ . '/RedisManager.php';

class RankManager
{
    private Redis $redis;

    private int $maxCount;

    public function __construct()
    {
        $config = require __DIR__ . '/config.php';

        $this->redis = RedisManager::getRedis();
        $this->maxCount = $config['max_count'];
    }

    /**
     * 校验 UID
     */
    private function validateUid(string $uid): void
    {
        if (!preg_match('/^[0-9]{1,20}$/', $uid)) {
            throw new InvalidArgumentException('Invalid UID');
        }
    }

    /**
     * 校验分数
     */
    private function validateScore(int $score): void
    {
        if ($score < 0 || $score > 9007199254740991) {
            throw new InvalidArgumentException('Invalid score');
        }
    }

    /**
     * 生成微秒时间戳
     */
    private function getTimestamp(): string
    {
        return sprintf('%.0f', microtime(true) * 1000000);
    }

    /**
     * 用户进入排行榜
     *
     * 返回：
     * > 0 : 榜单ID
     */
    public function join(string $uid, int $score): int
    {
        $this->validateUid($uid);
        $this->validateScore($score);

        $lua = <<<'LUA'

local uid = ARGV[1]
local score = tonumber(ARGV[2])
local timestamp = ARGV[3]
local maxCount = tonumber(ARGV[4])

-- 已经加入过排行榜
local oldBoard = redis.call('HGET', KEYS[1], uid)

if oldBoard then
    return tonumber(oldBoard)
end

-- 当前最新榜单
local lastBoard = redis.call('GET', KEYS[2])

if not lastBoard then
    redis.call('SET', KEYS[2], 1)
    lastBoard = '1'
end

local board = tonumber(lastBoard)

local count = tonumber(
    redis.call('HGET', KEYS[3], tostring(board)) or '0'
)

-- 当前榜单满员，创建下一个榜单
if count >= maxCount then

    board = board + 1

    redis.call('SET', KEYS[2], board)

    count = 0

end

-- 时间戳和UID全部按字符串补零
local member =
    string.rep('0', 20 - string.len(timestamp)) ..
    timestamp .. '_' ..
    string.rep('0', 20 - string.len(uid)) ..
    uid

local rankKey = ARGV[5] .. board

-- 加入ZSET
redis.call('ZADD', rankKey, -score, member)

-- 保存用户数据
redis.call('HSET', KEYS[1], uid, board)
redis.call('HSET', KEYS[4], uid, score)
redis.call('HSET', KEYS[5], uid, member)

-- 更新榜单人数
redis.call('HSET', KEYS[3], tostring(board), count + 1)

return board

LUA;

        $result = $this->redis->eval(
            $lua,
            [
                'rank:user:board',
                'rank:board:last',
                'rank:board:count',
                'rank:user:score',
                'rank:user:member',

                $uid,
                (string)$score,
                $this->getTimestamp(),
                (string)$this->maxCount,
                'rank:board:'
            ],
            5
        );

        return (int)$result;
    }

    /**
     * 更新用户分数
     *
     * 返回：
     * -1 : 用户不存在
     *  0 : 分数没有变化
     *  1 : 更新成功
     */
    public function updateScore(string $uid, int $score): int
    {
        $this->validateUid($uid);
        $this->validateScore($score);

        $lua = <<<'LUA'

local uid = ARGV[1]
local newScore = tonumber(ARGV[2])
local timestamp = ARGV[3]

local board = redis.call('HGET', KEYS[1], uid)

if not board then
    return -1
end

local oldScore = redis.call('HGET', KEYS[2], uid)

local oldMember = redis.call('HGET', KEYS[3], uid)

if not oldScore or not oldMember then
    return -1
end

-- 分数相同，不修改时间戳
if tonumber(oldScore) == newScore then
    return 0
end

local rankKey = ARGV[4] .. board

-- 删除旧Member
redis.call('ZREM', rankKey, oldMember)

-- 创建新Member
local newMember =
    string.rep('0', 20 - string.len(timestamp)) ..
    timestamp .. '_' ..
    string.rep('0', 20 - string.len(uid)) ..
    uid

-- 更新排名
redis.call('ZADD', rankKey, -newScore, newMember)

-- 更新用户数据
redis.call('HSET', KEYS[2], uid, newScore)
redis.call('HSET', KEYS[3], uid, newMember)

return 1

LUA;

        return (int)$this->redis->eval(
            $lua,
            [
                'rank:user:board',
                'rank:user:score',
                'rank:user:member',

                $uid,
                (string)$score,
                $this->getTimestamp(),
                'rank:board:'
            ],
            3
        );
    }

    /**
     * 获取指定榜单
     */
    public function getRankList(int $boardId): array
    {
        if ($boardId <= 0) {
            return [];
        }

        $key = 'rank:board:' . $boardId;

        $members = $this->redis->zRange(
            $key,
            0,
            -1,
            true
        );

        $result = [];

        $rank = 1;

        foreach ($members as $member => $redisScore) {

            $parts = explode('_', (string)$member, 2);

            if (count($parts) !== 2) {
                continue;
            }

            $timestamp = ltrim($parts[0], '0');
            $uid = ltrim($parts[1], '0');

            $timestamp = $timestamp === '' ? '0' : $timestamp;
            $uid = $uid === '' ? '0' : $uid;

            $result[] = [
                'uid' => $uid,
                'score' => (int)round(-$redisScore),
                'timestamp' => $timestamp,
                'rank' => $rank
            ];

            $rank++;
        }

        return $result;
    }

    /**
     * 获取用户排名
     */
    public function getUserRank(string $uid): ?array
    {
        $boardId = $this->redis->hGet(
            'rank:user:board',
            $uid
        );

        if (!$boardId) {
            return null;
        }

        $member = $this->redis->hGet(
            'rank:user:member',
            $uid
        );

        if (!$member) {
            return null;
        }

        $rank = $this->redis->zRank(
            'rank:board:' . $boardId,
            $member
        );

        if ($rank === false) {
            return null;
        }

        return [
            'uid' => $uid,
            'board_id' => (int)$boardId,
            'rank' => $rank + 1
        ];
    }

    /**
     * 获取最新榜单ID
     */
    public function getLastBoardId(): int
    {
        return (int)(
            $this->redis->get('rank:board:last') ?: 0
        );
    }

    /**
     * 获取榜单人数
     */
    public function getBoardCount(int $boardId): int
    {
        return (int)$this->redis->hGet(
            'rank:board:count',
            (string)$boardId
        );
    }

    /**
     * 获取榜单最大人数
     */
    public function getMaxCount(): int
    {
        return $this->maxCount;
    }
}
