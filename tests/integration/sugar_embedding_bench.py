"""Compare Python List<Float> transfer with client-side FloatVector encoding."""

import statistics
import struct
import time

import ydb


DIMENSIONS = 768
REPEATS = 5
SECONDS_PER_RUN = 2
VECTOR = [i / DIMENSIONS for i in range(DIMENSIONS)]
LIST_TYPE = ydb.ListType(ydb.PrimitiveType.Float)

CASES = (
    (
        "ListFloat_Knn",
        'DECLARE $embedding AS List<Float>; '
        'SELECT Untag(Knn::ToBinaryStringFloat($embedding), "FloatVector");',
        lambda: (VECTOR, LIST_TYPE),
    ),
    (
        "Bytes_Client",
        "DECLARE $embedding AS String; SELECT $embedding;",
        lambda: (struct.pack(f"<{DIMENSIONS}f", *VECTOR) + b"\x01", ydb.PrimitiveType.String),
    ),
)


def execute(pool, case):
    _, statement, value = case
    result = pool.execute_with_retries(statement, {"$embedding": value()})
    return result[0].rows[0][0]


def timed_run(pool, case, iterations):
    start = time.perf_counter_ns()
    for _ in range(iterations):
        execute(pool, case)
    return time.perf_counter_ns() - start


def iterations_for_two_seconds(pool, case):
    iterations = 32
    while True:
        elapsed = timed_run(pool, case, iterations)
        if elapsed >= 150_000_000:
            return max(1, round(iterations * SECONDS_PER_RUN * 1_000_000_000 / elapsed))
        iterations *= 2


def main():
    config = ydb.DriverConfig(
        endpoint="localhost:2136",
        database="/local",
        credentials=ydb.AnonymousCredentials(),
        disable_discovery=True,
    )
    with ydb.Driver(config) as driver:
        driver.wait(fail_fast=True, timeout=20)
        with ydb.QuerySessionPool(driver) as pool:
            server_bytes, client_bytes = (execute(pool, case) for case in CASES)
            if server_bytes != client_bytes:
                raise AssertionError("client and server serialized embeddings differ")
            print(f"Python {time.strftime('%Y-%m-%d')}; ydb {ydb.__version__}")
            print(f"Vector: {DIMENSIONS} Float32 values; result: {len(client_bytes)} bytes; equal: yes")
            for case in CASES:
                for _ in range(10):
                    execute(pool, case)
            counts = {case[0]: iterations_for_two_seconds(pool, case) for case in CASES}
            results = {case[0]: [] for case in CASES}
            for repeat in range(REPEATS):
                for case in CASES[repeat % 2 :] + CASES[: repeat % 2]:
                    name = case[0]
                    iterations = counts[name]
                    elapsed = timed_run(pool, case, iterations)
                    ns_per_op = elapsed / iterations
                    results[name].append(ns_per_op)
                    print(f"{name} run={repeat + 1} n={iterations} ns/op={ns_per_op:.0f}")
            server_ns = statistics.median(results[CASES[0][0]])
            client_ns = statistics.median(results[CASES[1][0]])
            print(f"medians: ListFloat_Knn={server_ns:.0f} ns/op, Bytes_Client={client_ns:.0f} ns/op")
            print(f"ratio: {server_ns / client_ns:.2f}x")


if __name__ == "__main__":
    main()
