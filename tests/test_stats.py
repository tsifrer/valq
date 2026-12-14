import asyncio

SLOW = "tests.test_stats.slow"


async def slow():
    await asyncio.sleep(0.5)


async def test_empty_queue_has_zero_stats(make_queue):
    stats = await make_queue("datahub").stats()

    assert stats.ready == 0
    assert stats.running == 0


async def test_ready_depth_matches_enqueued_jobs(make_queue):
    q = make_queue("datahub", tasks=[slow])
    for _ in range(3):
        await q.tasks[SLOW].enqueue()

    stats = await q.stats()

    assert stats.ready == 3
    assert stats.running == 0


async def test_running_counts_jobs_across_workers(
    make_queue, background, until, job_status
):
    q = make_queue("datahub", tasks=[slow])
    job_ids = [(await q.tasks[SLOW].enqueue()).job_id for _ in range(3)]
    for _ in range(2):
        background(make_queue("datahub", tasks=[slow], max_jobs=1))

    async def two_running():
        statuses = [await job_status(q, job_id) for job_id in job_ids]
        return statuses.count("running") == 2

    await until(two_running)
    stats = await q.stats()

    assert stats.running == 2
    assert stats.ready == 1


async def test_drained_queue_has_zero_stats(make_queue):
    q = make_queue("datahub", tasks=[slow])
    await q.tasks[SLOW].enqueue()
    await q.run(burst=True)

    stats = await q.stats()

    assert stats.ready == 0
    assert stats.running == 0
