extension AsyncSequence {
    /// Wraps values in success and emits an upstream error as a final failure.
    ///
    /// Normal completion emits no additional element. After an error, iteration
    /// ends without retrying the upstream. Cancellation reaches the upstream
    /// through the consuming task; if it throws, that error becomes a failure.
    public func result() -> AsyncResultSequence<Self> {
        AsyncResultSequence(base: self)
    }
}

/// A lazy, nonthrowing sequence of upstream values and their typed failure.
nonisolated public struct AsyncResultSequence<Base: AsyncSequence>: AsyncSequence {
    /// Each upstream value or terminal failure wrapped in `Result`.
    public typealias Element = Result<Base.Element, Base.Failure>

    /// This operator converts upstream failures into result elements.
    public typealias Failure = Never

    private let base: Base

    fileprivate init(base: Base) {
        self.base = base
    }

    /// Creates an iterator over the base sequence's values and terminal failure.
    public func makeAsyncIterator() -> Iterator {
        Iterator(base: base.makeAsyncIterator())
    }

    /// An iterator that yields successes and then at most one failure result.
    public struct Iterator: AsyncIteratorProtocol {
        private var base: Base.AsyncIterator
        private var finished = false

        fileprivate init(base: Base.AsyncIterator) {
            self.base = base
        }

        /// Returns the next success result, a final failure result, or `nil` on completion.
        public mutating func next() async -> Element? {
            await next(isolation: nil)
        }

        /// Returns the next result while preserving the supplied consumer isolation.
        /// - Parameter actor: The actor isolation used to request the next base value.
        public mutating func next(
            isolation actor: isolated (any Actor)?
        ) async -> Element? {
            guard !finished else { return nil }
            do throws(Base.Failure) {
                guard let value = try await base.next(isolation: actor) else {
                    finished = true
                    return nil
                }
                return .success(value)
            } catch {
                finished = true
                return .failure(error)
            }
        }
    }
}

extension AsyncResultSequence: Sendable where Base: Sendable {}
