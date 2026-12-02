//
//  Future.swift
//  AsyncOperators
//
//  Created by Joshua Homann on 11/15/26.
//

import Synchronization

/// A one-element async sequence that runs or returns its result according to
/// the factory used to create it.
nonisolated public final class Future<Element: Sendable, Failure: Error>: Sendable {

    /// The isolated asynchronous work that produces the future's element.
    public typealias WorkFactory = @Sendable @isolated(any) () async throws(Failure) -> Element

    /// The task used to run eager or started lazy work.
    public typealias WorkTask = Task<Result<Element, Failure>, Never>

    /// The iterator type returned by `makeAsyncIterator()`.
    public typealias AsyncIterator = Iterator

    /// The internal lifecycle of a future.
    public enum State: Sendable {
        /// Work is stored and starts when an iterator first requests a value.
        case lazy(WorkFactory)
        /// Work is running or has completed with a stored result.
        case task(WorkTask)
        /// A value or failure is ready to be emitted.
        case result(Result<Element, Failure>)
        /// Iteration waits for a value until the continuation is finished.
        case never(
            AsyncStream<Element>,
            AsyncStream<Element>.Continuation
        )
        /// Iteration completes without producing a value.
        case empty
    }

    private let lockedState: Mutex<State>

    private init(state: State) {
        lockedState = .init(state)
    }

    deinit {
        switch lockedState.withLock(\.self) {
        case .task(let task):
            task.cancel()
        case .never(_, let continuation):
            continuation.finish()
        default:
            break
        }
    }

    private static func run(
        isolated isolation: any Actor?,
        workFactory: @escaping WorkFactory
    ) -> WorkTask {
        .init { [workFactory] in
            _ = isolation
            do throws(Failure) {
                return .success(try await workFactory())
            } catch {
                return .failure(error)
            }
        }
    }

    /// Creates an iterator that can consume this future's result once.
    public func makeAsyncIterator() -> AsyncIterator {
        Iterator(future: self)
    }

    /// An iterator that yields a future's element at most once.
    public final class Iterator: AsyncIteratorProtocol, Sendable {
        private let future: Future
        private let lockedIsFinished = Mutex(false)
        fileprivate init(future: Future) {
            self.future = future
        }

        /// Returns the future's element or `nil` after it has already been read.
        public func next() async throws(Failure) -> Element? {
            try await next(isolation: nil)
        }

        /// Returns the future's element using the supplied consumer isolation.
        /// - Parameter actor: The actor isolation used when starting lazy work.
        public func next(
            isolation actor: isolated (any Actor)?
        ) async throws(Failure) -> Element? {
            guard !Task.isCancelled else { return nil }
            let isFinished = lockedIsFinished.withLock { isFinished in
                defer { isFinished = true }
                return isFinished
            }
            guard !isFinished else { return nil }
            let state = future.lockedState.withLock { state in
                if case .lazy(let workFactory) = state {
                    state = .task(Future.run(isolated: actor, workFactory: workFactory))
                }
                return copy state
            }
            switch state {
            case .lazy:
                assertionFailure("Impossible \(#file) \(#function) \(#line)")
                return nil
            case .task(let task):
                return try await task.value.get()
            case .result(let result):
                return try result.get()
            case .never(let stream, _):
                var iterator = stream.makeAsyncIterator()
                return await iterator.next(isolation: actor)
            case .empty:
                return nil
            }
        }
    }
}

nonisolated extension Future {
    /// Starts work immediately and stores its result for iteration.
    /// - Parameters:
    ///   - isolation: The actor isolation captured by the work task.
    ///   - workFactory: The async operation that produces the element.
    public convenience init(
        isolated isolation: any Actor? = #isolation,
        @_inheritActorContext workFactory: @escaping WorkFactory
    ) {
        self.init(state: .task(Self.run(isolated: isolation, workFactory: workFactory)))
    }

    /// Starts the work factory on a detached task.
    /// - Parameter workFactory: The async operation that produces the element.
    public static func detached(workFactory: @escaping WorkFactory) -> Self {
        Self.init(isolated: nil, workFactory: workFactory)
    }

    /// Defers starting work until the first iterator requests an element.
    /// - Parameter workFactory: The async operation that produces the element.
    public static func lazy(@_inheritActorContext workFactory: @escaping WorkFactory) -> Self {
        Self(state: .lazy(workFactory))
    }

    /// Creates a future that immediately yields a value with an explicit failure type.
    /// - Parameters:
    ///   - value: The element to yield.
    ///   - failureOfType: The failure type for the returned future.
    public static func just(
        _ value: Element,
        failureOfType: Failure.Type = Failure.self
    ) -> Self {
        Self(state: .result(.success(value)))
    }

    /// Creates a nonthrowing future that immediately yields a value.
    /// - Parameter value: The element to yield.
    public static func just(
        _ value: Element
    ) -> Self where Failure == Never {
        Self(state: .result(.success(value)))
    }

    /// Creates a future that immediately throws the supplied failure.
    /// - Parameters:
    ///   - valueOfType: The element type for the returned future.
    ///   - failure: The failure emitted by iteration.
    public static func fail(
        valueOfType: Element.Type = Element.self,
        failure: Failure
    ) -> Self {
        Self(state: .result(.failure(failure)))
    }

    /// Creates a future that waits for a value or failure until its continuation ends.
    /// - Parameters:
    ///   - valueOfType: The element type for the returned future.
    ///   - failureOfType: The failure type for the returned future.
    public static func never(
        valueOfType: Element.Type = Element.self,
        failureOfType: Failure.Type = Failure.self
    ) -> Self {
        let (output, input) = AsyncStream<Element>.makeStream()
        return Self(state: .never(output, input))
    }

    /// Creates a nonthrowing future that waits for a value until its continuation ends.
    /// - Parameter valueOfType: The element type for the returned future.
    public static func never(
        valueOfType: Element.Type = Element.self
    ) -> Self where Failure == Never {
        let (output, input) = AsyncStream<Element>.makeStream()
        return Self(state: .never(output, input))
    }

    /// Creates a future that immediately completes without a value.
    /// - Parameters:
    ///   - valueOfType: The element type for the returned future.
    ///   - failureOfType: The failure type for the returned future.
    public static func empty(
        valueOfType: Element.Type = Element.self,
        failureOfType: Failure.Type = Failure.self
    ) -> Self {
        Self(state: .empty)
    }

    /// Creates a nonthrowing future that immediately completes without a value.
    /// - Parameter valueOfType: The element type for the returned future.
    public static func empty(
        valueOfType: Element.Type = Element.self
    ) -> Self where Failure == Never {
        Self(state: .empty)
    }
}
