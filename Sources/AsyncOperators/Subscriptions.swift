import Synchronization

/// Owns subscription tasks and cancels them together or on deinitialization.
public final class Subscriptions: Sendable {
    private let cancellations = Mutex<[@Sendable () -> Void]>([])

    /// Creates an empty collection of cancellation actions.
    public init() {}

    deinit {
        cancelAll()
    }

    /// Adds a task's cancellation action to this collection.
    /// - Parameters:
    ///   - perform: The cancellation action to run when this collection is cancelled.
    public func onCancel(
        perform operation: @escaping @Sendable () -> Void
    ) {
        cancellations.withLock { cancellations in
            cancellations.append(operation)
        }
    }

    /// Cancels every stored task and runs all stored cancellation actions.
    /// The collection is empty afterward and can accept new actions.
    public func cancelAll() {
        let cancellations = cancellations.withLock { cancellations in
            let result = cancellations
            cancellations.removeAll()
            return result
        }

        for cancel in cancellations {
            cancel()
        }
    }

    /// Stores a task so it is cancelled with this collection.
    /// - Parameters:
    ///   - lhs: The collection that owns the cancellation action.
    ///   - rhs: The task to cancel when the collection is cancelled.
    public static func += <Success, Failure: Error>(
        lhs: Subscriptions,
        rhs: Task<Success, Failure>
    ) {
        lhs.onCancel(perform: rhs.cancel)
    }

    /// Stores a custom cancellation action in this collection.
    /// - Parameters:
    ///   - lhs: The collection that owns the cancellation action.
    ///   - rhs: The action to run when the collection is cancelled.
    public static func += (
        lhs: Subscriptions,
        rhs: @escaping @Sendable () -> Void
    ) {
        lhs.onCancel(perform: rhs)
    }
}
