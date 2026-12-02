import AsyncOperators
import Testing

@Suite("Future", .timeLimit(.minutes(1)))
struct FutureTests {
    @Test("Just replays its value once per iterator")
    func justReplays() async {
        let future = Future.just(42)
        let first = future.makeAsyncIterator()
        #expect(await first.next() == 42)
        #expect(await first.next() == nil)
        #expect(await first.next() == nil)
        #expect(await future.makeAsyncIterator().next() == 42)
    }

    @Test("An optional nil is an element, not completion")
    func optionalElement() async {
        let iterator = Future<Int?, Never>.just(nil).makeAsyncIterator()
        let value = await iterator.next()
        #expect(value != nil)
        #expect(value! == nil)
        #expect(await iterator.next() == nil)
    }

    @Test("Failure is typed, terminal, and replayed to new iterators")
    func failureReplays() async throws {
        let future = Future<Int, FixtureError>.fail(failure: .expected)
        for _ in 0..<2 {
            let iterator = future.makeAsyncIterator()
            do {
                _ = try await iterator.next()
                Issue.record("Expected the future to throw")
            } catch {
                let typedError: FixtureError = error
                #expect(typedError == .expected)
            }
            #expect(try await iterator.next() == nil)
        }
    }

    @Test("Empty completes every iterator without a value")
    func emptyCompletes() async throws {
        let future = Future<Int, Never>.empty()
        let iterator = future.makeAsyncIterator()
        #expect(await iterator.next() == nil)
        #expect(await iterator.next() == nil)
        #expect(await future.makeAsyncIterator().next() == nil)
        let throwing = Future<Int, FixtureError>.empty()
        #expect(try await throwing.makeAsyncIterator().next() == nil)
    }

    @Test("Eager work starts before iteration and runs only once")
    func eagerWork() async {
        let (started, signal) = AsyncStream<Void>.makeStream()
        let calls = Recorder<Int>()
        let future = Future<Int, Never> {
            calls.append(1)
            signal.yield(())
            return 42
        }
        var start = started.makeAsyncIterator()
        _ = await start.next()
        #expect(calls.values == [1])
        #expect(await future.makeAsyncIterator().next() == 42)
        #expect(await future.makeAsyncIterator().next() == 42)
        #expect(calls.values == [1])
    }

    @Test("Lazy work starts on demand and is shared across concurrent iterators")
    func lazyWork() async {
        let calls = Recorder<Int>()
        let future = Future<Int, Never>.lazy {
            calls.append(1)
            return 42
        }
        let first = future.makeAsyncIterator()
        let second = future.makeAsyncIterator()
        #expect(calls.values.isEmpty)
        async let a = first.next()
        async let b = second.next()
        let results = await (a, b)
        #expect(results.0 == 42)
        #expect(results.1 == 42)
        #expect(await first.next() == nil)
        #expect(await future.makeAsyncIterator().next() == 42)
        #expect(calls.values == [1])
    }

    @Test("Work factory errors preserve their declared failure type")
    func workFailure() async {
        let future = Future<Int, FixtureError> { () throws(FixtureError) -> Int in
            throw .expected
        }
        do {
            _ = try await future.makeAsyncIterator().next()
            Issue.record("Expected the work factory error")
        } catch {
            let typedError: FixtureError = error
            #expect(typedError == .expected)
        }
    }

    @Test("A cancelled consumer does not start lazy work or exhaust its iterator")
    func cancelledBeforeNext() async {
        let calls = Recorder<Int>()
        let future = Future<Int, Never>.lazy {
            calls.append(1)
            return 42
        }
        let iterator = future.makeAsyncIterator()
        let task = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return await iterator.next()
        }
        #expect(await task.value == nil)
        #expect(calls.values.isEmpty)
        #expect(await iterator.next() == 42)
    }

    @Test("Never finishes a cancelled wait without emitting")
    func neverCancellation() async {
        let future = Future<Int, Never>.never()
        let iterator = future.makeAsyncIterator()
        let task = Task { await iterator.next() }
        task.cancel()
        #expect(await task.value == nil)
    }

    @Test("Releasing an eager future cancels its work")
    func deinitCancelsWork() async {
        let (started, signal) = AsyncStream<Void>.makeStream()
        let (cancelled, cancellation) = AsyncStream<Void>.makeStream()
        let (gate, finish) = AsyncStream<Void>.makeStream()
        defer { finish.finish() }
        var future: Future<Int, Never>? = Future {
            await withTaskCancellationHandler {
                signal.yield(())
                var iterator = gate.makeAsyncIterator()
                _ = await iterator.next()
                return 42
            } onCancel: {
                cancellation.yield(())
            }
        }
        weak var weakFuture = future
        var start = started.makeAsyncIterator()
        _ = await start.next()
        future = nil
        #expect(weakFuture == nil)
        var cancellationIterator = cancelled.makeAsyncIterator()
        _ = await cancellationIterator.next()
    }

    @Test("Work factories preserve MainActor isolation")
    @MainActor
    func actorIsolation() async {
        let eager = Future<Int, Never> {
            MainActor.preconditionIsolated()
            return 1
        }
        let lazy = Future<Int, Never>.lazy {
            MainActor.preconditionIsolated()
            return 2
        }
        #expect(await eager.makeAsyncIterator().next(isolation: MainActor.shared) == 1)
        #expect(await lazy.makeAsyncIterator().next(isolation: MainActor.shared) == 2)
    }

    @Test("Detached factory delivers its result")
    func detachedWork() async {
        let future = Future<Int, Never>.detached { 42 }
        #expect(await future.makeAsyncIterator().next() == 42)
    }
}
