private final class SubscriptionLifetime: Sendable {
    static let shared = SubscriptionLifetime()
}

extension AsyncSequence where Element: Sendable {
    /// Consumes this sequence without retaining the object passed to
    /// `referencing`. If the object is released, iteration ends and reports
    /// `.cancelled` through `onComplete`. A release during a pending upstream
    /// read is observed when that read resumes.
    /// - Parameters:
    ///   - isolation: The actor isolation inherited by the consuming task.
    ///   - reference: An object used by the callback and held weakly by this method.
    ///   - onComplete: An optional callback for completion, cancellation, or failure.
    ///   - perform: A synchronous callback invoked with the live reference and each element.
    /// - Returns: The consuming task, which can be cancelled or awaited.
    public func subscribe<Reference: AnyObject>(
        isolation: isolated (any Actor)? = #isolation,
        referencing reference: Reference,
        onComplete: ((AsyncSequenceCompletion<Failure>) -> Void)? = nil,
        _ perform: @escaping (Reference, Element) -> Void
    ) -> Task<Void, Never> {
        Task { [weak reference] in
            _ = isolation

            do throws(Failure) {
                for try await element in self {
                    guard !Task.isCancelled, let reference else {
                        onComplete?(.cancelled)
                        return
                    }
                    perform(reference, element)
                }
                if Task.isCancelled || reference == nil {
                    onComplete?(.cancelled)
                } else {
                    onComplete?(.finished)
                }
            } catch {
                onComplete?(Task.isCancelled || reference == nil ? .cancelled : .error(error))
            }
        }
    }

    /// Awaits each handler without retaining the object passed to `referencing`.
    /// If the object is released, iteration ends and reports `.cancelled`
    /// through `onComplete`. A release during a pending upstream read is
    /// observed when that read resumes.
    ///
    /// - Warning: The reference is held strongly while its handler is running.
    ///   Any asynchronous work awaited by the handler extends the object's
    ///   lifetime until that iteration completes.
    /// - Parameters:
    ///   - isolation: The actor isolation inherited by the consuming task.
    ///   - reference: An object used by the callback and held weakly between iterations.
    ///   - onComplete: An optional callback for completion, cancellation, or failure.
    ///   - perform: An asynchronous callback awaited with the live reference and each element.
    /// - Returns: The consuming task, which can be cancelled or awaited.
    public func forEach<Reference: AnyObject & Sendable>(
        isolation: isolated (any Actor)? = #isolation,
        referencing reference: Reference,
        onComplete: ((AsyncSequenceCompletion<Failure>) -> Void)? = nil,
        _ perform: @escaping (Reference, Element) async -> Void
    ) -> Task<Void, Never> {
        Task { [weak reference] in
            _ = isolation

            do throws(Failure) {
                for try await element in self {
                    guard !Task.isCancelled, let reference else {
                        onComplete?(.cancelled)
                        return
                    }
                    await perform(reference, element)
                }
                if Task.isCancelled || reference == nil {
                    onComplete?(.cancelled)
                } else {
                    onComplete?(.finished)
                }
            } catch {
                onComplete?(Task.isCancelled || reference == nil ? .cancelled : .error(error))
            }
        }
    }
}

extension AsyncSequence where Element: Sendable {
    /// Consumes this sequence in a task that inherits the caller's isolation.
    ///
    /// The completion closure is called exactly once when iteration finishes,
    /// observes cancellation, or throws.
    /// - Parameters:
    ///   - isolation: The actor isolation inherited by the consuming task.
    ///   - onComplete: An optional callback for completion, cancellation, or failure.
    ///   - perform: A synchronous callback invoked for each element.
    /// - Returns: The consuming task, which can be cancelled or awaited.
    public func subscribe(
        isolation: isolated (any Actor)? = #isolation,
        onComplete: ((AsyncSequenceCompletion<Failure>) -> Void)? = nil,
        _ perform: @escaping (Element) -> Void
    ) -> Task<Void, Never> {
        subscribe(
            isolation: isolation,
            referencing: SubscriptionLifetime.shared,
            onComplete: onComplete
        ) { _, element in
            perform(element)
        }
    }

    /// Consumes this sequence in a task that awaits each value handler before
    /// requesting the next value.
    /// - Parameters:
    ///   - isolation: The actor isolation inherited by the consuming task.
    ///   - onComplete: An optional callback for completion, cancellation, or failure.
    ///   - perform: An asynchronous callback awaited for each element.
    /// - Returns: The consuming task, which can be cancelled or awaited.
    public func forEach(
        isolation: isolated (any Actor)? = #isolation,
        onComplete: ((AsyncSequenceCompletion<Failure>) -> Void)? = nil,
        _ perform: @escaping (Element) async -> Void
    ) -> Task<Void, Never> {
        forEach(
            isolation: isolation,
            referencing: SubscriptionLifetime.shared,
            onComplete: onComplete
        ) { _, element in
            await perform(element)
        }
    }
}

extension AsyncSequence where Failure == Never, Element: Sendable {
    /// Assigns each element to a writable key path without retaining the target.
    /// The task ends with `.cancelled` when the target is released.
    /// - Parameters:
    ///   - isolation: The actor isolation inherited by the consuming task.
    ///   - target: The object whose property receives each element; held weakly.
    ///   - keyPath: The writable property updated with each element.
    /// - Returns: The consuming task, which can be cancelled or awaited.
    public func assign<Target: AnyObject>(
        isolation: isolated (any Actor)? = #isolation,
        on target: Target,
        to keyPath: ReferenceWritableKeyPath<Target, Element>
    ) -> Task<Void, Never> {
        subscribe(isolation: isolation, referencing: target) { target, value in
            target[keyPath: keyPath] = value
        }
    }

    /// Assigns each tuple element to the corresponding writable key path.
    /// The task ends with `.cancelled` when the target is released.
    /// - Parameters:
    ///   - isolation: The actor isolation inherited by the consuming task.
    ///   - target: The object whose properties receive the tuple values; held weakly.
    ///   - keyPaths: Writable properties matching the tuple elements in order.
    /// - Returns: The consuming task, which can be cancelled or awaited.
    @discardableResult
    public func assign<each Value, Target: AnyObject>(
        isolation: isolated (any Actor)? = #isolation,
        on target: Target,
        to keyPaths: repeat ReferenceWritableKeyPath<Target, each Value>
    ) -> Task<Void, Never> where Element == (repeat each Value) {
        subscribe(isolation: isolation, referencing: target) { target, values in
            for (value, keyPath) in repeat (each values, each keyPaths) {
                target[keyPath: keyPath] = value
            }
        }
    }
}
