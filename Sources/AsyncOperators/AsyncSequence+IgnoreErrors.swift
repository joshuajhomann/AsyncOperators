extension AsyncSequence {
    /// Forwards values and finishes normally when this sequence throws.
    ///
    /// The first error ends iteration; this operator does not retry or resume
    /// the upstream sequence. Cancellation is forwarded through the consuming task.
    public func ignoreErrors() -> AsyncIgnoreErrorsSequence<Self> {
        AsyncIgnoreErrorsSequence(base: self)
    }
}

/// A lazy sequence that replaces upstream errors with normal completion.
nonisolated public struct AsyncIgnoreErrorsSequence<Base: AsyncSequence>: AsyncSequence {
    /// The element type of the upstream sequence.
    public typealias Element = Base.Element

    /// Errors are converted to normal completion.
    public typealias Failure = Never

    private let base: Base

    fileprivate init(base: Base) {
        self.base = base
    }

    /// Creates an iterator over the base sequence, swallowing its errors.
    public func makeAsyncIterator() -> Iterator {
        Iterator(base: base.makeAsyncIterator())
    }

    /// An iterator that ends normally if the upstream throws.
    public struct Iterator: AsyncIteratorProtocol {
        private var base: Base.AsyncIterator
        private var finished = false

        fileprivate init(base: Base.AsyncIterator) {
            self.base = base
        }

        /// Returns the next value, or `nil` after normal completion or an error.
        public mutating func next() async -> Element? {
            await next(isolation: nil)
        }

        /// Returns the next value while preserving the supplied consumer isolation.
        /// - Parameter actor: The actor isolation used to request the next base value.
        public mutating func next(
            isolation actor: isolated (any Actor)?
        ) async -> Element? {
            guard !finished else { return nil }
            do {
                let element = try await base.next(isolation: actor)
                if element == nil { finished = true }
                return element
            } catch {
                finished = true
                return nil
            }
        }
    }
}

extension AsyncIgnoreErrorsSequence: Sendable where Base: Sendable {}
