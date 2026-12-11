
<?php

require_once __DIR__ . '/RedisManager.php';
require_once __DIR__ . '/RankManager.php';

class RankWatcher
{
    private Redis $redis;

    private RankManager $rankManager;

    private $pushCallback;

    private string $lockKey = 'rank:watch:lock';

    private int $lockExpire;

    public function __construct(
        RankManager $rankManager,
        callable $pushCallback
    ) {
        $this->redis = RedisManager::getRedis();

        $this->rankManager = $rankManager;

        $this->pushCallback = $pushCallback;

        $config = require __DIR__ . '/config.php';

        $this->lockExpire = $config['lock_expire'];
    }

    /**
     * 获取分布式锁
     */
    private function acquireLock(): ?string
    {
        $token = bin2hex(random_bytes(16));

        $result = $this->redis->set(
            $this->lockKey,
            $token,
            [
                'nx',
                'ex' => $this->lockExpire
            ]
        );

        return $result ? $token : null;
    }

    /**
     * 释放分布式锁
     */
    private function releaseLock(string $token): void
    {
        $lua = <<<'LUA'

if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end

return 0

LUA;

        $this->redis->eval(
            $lua,
            [$this->lockKey, $token],
            1
        );
    }

    /**
     * 保存排名快照
     *
     * 使用Lua保证替换过程原子性
     */
    private function saveSnapshot(
        int $boardId,
        array $currentRanks
    ): void {

        $key = 'rank:snapshot:' . $boardId;

        $lua = <<<'LUA'

redis.call('DEL', KEYS[1])

for i = 1, #ARGV, 2 do

    redis.call(
        'HSET',
        KEYS[1],
        ARGV[i],
        ARGV[i + 1]
    )

end

return 1

LUA;

        $args = [$key];

        foreach ($currentRanks as $uid => $rank) {
            $args[] = (string)$uid;
            $args[] = (string)$rank;
        }

        $this->redis->eval(
            $lua,
            $args,
            1
        );
    }

    /**
     * 检测单个榜单
     */
    private function checkBoard(int $boardId): void
    {
        
        $list = $this->rankManager->getRankList($boardId);

        $snapshotKey = 'rank:snapshot:' . $boardId;

        $oldRanks = $this->redis->hGetAll($snapshotKey);

        $hasSnapshot = $this->redis->exists($snapshotKey);

        $currentRanks = [];

        foreach ($list as $item) {

            $uid = (string)$item['uid'];

            $newRank = (int)$item['rank'];

            $currentRanks[$uid] = $newRank;

            // 首次初始化快照
            if (!$hasSnapshot) {

                ($this->pushCallback)(
                    $uid,
                    [
                        'type' => 'rank_init',
                        'board_id' => $boardId,
                        'uid' => $uid,
                        'new_rank' => $newRank,
                        'score' => $item['score']
                    ]
                );

                continue;
            }

            $oldRank = $oldRanks[$uid] ?? null;

            // 新加入的用户
            if ($oldRank === null) {
                // echo 'pushCallback oldRank null'.PHP_EOL;
                ($this->pushCallback)(
                    $uid,
                    [
                        'type' => 'rank_init',
                        'board_id' => $boardId,
                        'uid' => $uid,
                        'new_rank' => $newRank,
                        'score' => $item['score']
                    ]
                );

                continue;
            }

            $oldRank = (int)$oldRank;

            // 排名没有发生变化
            if ($oldRank === $newRank) {
                continue;
            }
            // echo 'pushCallback rank change'.PHP_EOL;

            // 排名发生变化
            ($this->pushCallback)(
                $uid,
                [
                    'type' => 'rank_change',
                    'board_id' => $boardId,
                    'uid' => $uid,
                    'old_rank' => $oldRank,
                    'new_rank' => $newRank,
                    'score' => $item['score']
                ]
            );
        }

        // 持久化本轮快照
        $this->saveSnapshot(
            $boardId,
            $currentRanks
        );
    }

    /**
     * 检查全部榜单
     */
    public function check(): void
    {
        $token = $this->acquireLock();

        if ($token === null) {
            echo 'token null'.PHP_EOL;
            return;
        }
        
        try {

            $lastBoardId = $this->rankManager->getLastBoardId();

            // echo 'lastBoardId'.$lastBoardId.PHP_EOL;
            for ($boardId = 1; $boardId <= $lastBoardId; $boardId++) {

                $this->checkBoard($boardId);
            }

        } finally {

            $this->releaseLock($token);
        }
    }
}
