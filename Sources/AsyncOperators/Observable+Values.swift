import Observation

extension Observation.Observable where Self: AnyObject & Sendable {
    /// Produces the current value and every subsequently observed value.
    /// - Parameter keyPath: The observable property to track.
    /// - Returns: A sequence that ends when the observable object is released.
    public func values<Value: Sendable>(
        of keyPath: KeyPath<Self, Value> & Sendable,
        isolation: isolated (any Actor)? = #isolation
    ) -> some AsyncSequence<Value, Never> & Sendable {
        _ = isolation

        return Observations.untilFinished { [weak self] in
            guard let self else { return .finish }
            return .next(self[keyPath: keyPath])
        }
    }

    /// Produces observed values after the current value.
    /// - Parameter keyPath: The observable property to track.
    /// - Returns: A sequence that ends when the observable object is released.
    public func newValues<Value: Sendable>(
        of keyPath: KeyPath<Self, Value> & Sendable,
        isolation: isolated (any Actor)? = #isolation
    ) -> some AsyncSequence<Value, Never> & Sendable {
        values(of: keyPath, isolation: isolation).dropFirst()
    }
}
