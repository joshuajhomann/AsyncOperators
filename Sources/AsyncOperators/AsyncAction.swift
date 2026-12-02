import Observation
import Synchronization

/// Serializes executions of asynchronous work and aggregates their events.
nonisolated public final class AsyncAction<
    Input: Sendable,
    Element: Sendable,
    Failure: Error & Sendable
>: Observable, Sendable {
    private typealias Execution =
        @Sendable (Input, @Sendable (Element) -> Void) async throws(Failure) -> Void

    private struct State: Sendable {
        var isExternallyEnabled: Bool
        var isExecuting = false
    }

    private let observation = ObservationRegistrar()
    private let execution: Execution
    private let state: Mutex<State>
    private let subscriptions = Subscriptions()
    private let executionSubscription = Subscriptions()

    private let valuesPipe = Pipe<Element>()
    private let errorsPipe = Pipe<Failure>()
    private let enabledSubject: Subject<Bool>
    private let executingSubject = Subject(false)

    /// Successful elements aggregated from every execution.
    public var values: AsyncStream<Element> {
        valuesPipe.makeStream()
    }

    /// Underlying failures aggregated from every execution.
    public var errors: AsyncStream<Failure> {
        errorsPipe.makeStream()
    }

    /// A snapshot of whether the action is enabled and idle.
    public var isEnabled: Bool {
        observation.access(self, keyPath: \.isEnabled)
        return enabledSubject.value
    }

    /// A snapshot of whether work is currently executing.
    public var isExecuting: Bool {
        observation.access(self, keyPath: \.isExecuting)
        return executingSubject.value
    }

    /// The current enabled state followed by subsequent changes.
    public var isEnabledValues: AsyncStream<Bool> {
        enabledSubject.makeStream()
    }

    /// The current execution state followed by subsequent changes.
    public var isExecutingValues: AsyncStream<Bool> {
        executingSubject.makeStream()
    }

    private init(
        initiallyEnabled: Bool,
        execution: @escaping Execution
    ) {
        self.execution = execution
        state = Mutex(State(isExternallyEnabled: initiallyEnabled))
        enabledSubject = Subject(initiallyEnabled)
    }

    deinit {
        executionSubscription.cancelAll()
        subscriptions.cancelAll()
        valuesPipe.finish()
        errorsPipe.finish()
        enabledSubject.finish()
        executingSubject.finish()
    }

    /// Begins an execution immediately when the action is enabled and idle.
    /// Results and failures are delivered by `values` and `errors`.
    /// - Parameter input: The value passed to the work factory or operation.
    public func execute(_ input: Input) {
        let shouldExecute = withStateMutation { state in
            guard !state.isExecuting, state.isExternallyEnabled else { return false }
            state.isExecuting = true
            executingSubject.send(true)
            enabledSubject.send(false)
            return true
        }

        guard shouldExecute else { return }
        executionSubscription.cancelAll()

        let execution = self.execution
        let valuesPipe = self.valuesPipe
        let errorsPipe = self.errorsPipe

        // Register under the state lock so completion cannot make the action idle first.
        state.withLock { _ in
            executionSubscription += Task { [weak self] in
                defer { self?.completeExecution() }

                do throws(Failure) {
                    try await execution(input) { element in
                        guard !Task.isCancelled else { return }
                        valuesPipe.send(element)
                    }
                } catch {
                    guard !Task.isCancelled else { return }
                    errorsPipe.send(error)
                }
            }
        }
    }

    private func observe<Enabled: AsyncSequence<Bool, Never> & Sendable>(
        isolation: isolated (any Actor)?,
        enabledIf: Enabled
    ) {
        subscriptions += enabledIf.subscribe(isolation: isolation) { [weak self] enabled in
            guard let self else { return }
            observation.withMutation(of: self, keyPath: \.isEnabled) {
                state.withLock { state in
                    state.isExternallyEnabled = enabled
                    enabledSubject.send(enabled && !state.isExecuting)
                }
            }
        }
    }

    // Registrar callbacks may read these properties or reenter the action.
    // Keep both willSet and didSet notifications outside the state mutex.
    private func withStateMutation<Value: Sendable>(
        _ mutation: (inout State) -> Value
    ) -> Value {
        observation.withMutation(of: self, keyPath: \.isEnabled) {
            observation.withMutation(of: self, keyPath: \.isExecuting) {
                state.withLock { state in mutation(&state) }
            }
        }
    }

    private func completeExecution() {
        withStateMutation { state in
            state.isExecuting = false
            executingSubject.send(false)
            enabledSubject.send(state.isExternallyEnabled)
        }
    }
}

extension AsyncAction {
    /// Creates an action whose work factory returns an async sequence.
    ///
    /// The action is enabled by default, or follows `enabledIf` when supplied.
    /// - Parameters:
    ///   - isolation: The actor isolation used to consume the enablement sequence.
    ///   - enabledIf: An optional sequence that controls whether executions may start.
    ///   - workFactory: A factory that creates the sequence for each input.
    public convenience init<Enabled: AsyncSequence<Bool, Never> & Sendable, Work>(
        isolation: isolated (any Actor)? = #isolation,
        enabledIf: Enabled? = Optional<AsyncStream<Bool>>.none,
        @_inheritActorContext workFactory: @escaping @isolated(any) @Sendable (Input) -> Work
    )
    where
        Work: AsyncSequence & Sendable,
        Work.Element == Element,
        Work.Failure == Failure
    {
        self.init(
            initiallyEnabled: enabledIf == nil,
            execution: { (input, receive) async throws(Failure) in
                for try await element in await workFactory(input) {
                    guard !Task.isCancelled else { return }
                    receive(element)
                }
            }
        )
        if let enabledIf {
            observe(isolation: isolation, enabledIf: enabledIf)
        }
    }

    /// Creates an action whose async operation produces one element per input.
    /// - Parameters:
    ///   - isolation: The actor isolation used to consume the enablement sequence.
    ///   - enabledIf: An optional sequence that controls whether executions may start.
    ///   - operation: The async work that produces one element for each input.
    public convenience init<Enabled: AsyncSequence<Bool, Never> & Sendable>(
        isolation: isolated (any Actor)? = #isolation,
        enabledIf: Enabled? = Optional<AsyncStream<Bool>>.none,
        @_inheritActorContext operation:
            @escaping @isolated(any) @Sendable (Input) async throws(Failure) -> Element
    ) {
        self.init(
            initiallyEnabled: enabledIf == nil,
            execution: Self.makeExecution(operation: operation)
        )
        if let enabledIf {
            observe(isolation: isolation, enabledIf: enabledIf)
        }
    }

    private static func makeExecution(
        operation:
            @escaping @isolated(any) @Sendable (Input) async throws(Failure) -> Element
    ) -> Execution {
        { (input, receive) async throws(Failure) in
            receive(try await operation(input))
        }
    }

    private static func makeExecution(
        operation:
            @escaping @isolated(any) @Sendable () async throws(Failure) -> Element
    ) -> Execution {
        { (_, receive) async throws(Failure) in
            receive(try await operation())
        }
    }
}

extension AsyncAction where Input == Void {
    /// Begins an inputless execution immediately when the action is enabled and idle.
    public func execute() {
        execute(())
    }

    /// Creates an inputless action whose async operation produces one element.
    /// - Parameters:
    ///   - isolation: The actor isolation used to consume the enablement sequence.
    ///   - enabledIf: An optional sequence that controls whether executions may start.
    ///   - operation: The async work that produces one element per execution.
    public convenience init<Enabled: AsyncSequence<Bool, Never> & Sendable>(
        isolation: isolated (any Actor)? = #isolation,
        enabledIf: Enabled? = Optional<AsyncStream<Bool>>.none,
        @_inheritActorContext _ operation:
            @escaping @isolated(any) @Sendable () async throws(Failure) -> Element
    ) {
        self.init(
            initiallyEnabled: enabledIf == nil,
            execution: Self.makeExecution(operation: operation)
        )
        if let enabledIf {
            observe(isolation: isolation, enabledIf: enabledIf)
        }
    }
}

extension AsyncAction where Failure == Never {
    /// Creates a nonthrowing action whose async operation produces one element per input.
    /// - Parameters:
    ///   - isolation: The actor isolation used to consume the enablement sequence.
    ///   - enabledIf: An optional sequence that controls whether executions may start.
    ///   - operation: The nonthrowing async work that produces one element per input.
    public convenience init<Enabled: AsyncSequence<Bool, Never> & Sendable>(
        isolation: isolated (any Actor)? = #isolation,
        enabledIf: Enabled? = Optional<AsyncStream<Bool>>.none,
        @_inheritActorContext operation: @escaping @isolated(any) @Sendable (Input) async -> Element
    ) {
        self.init(
            initiallyEnabled: enabledIf == nil,
            execution: Self.makeExecution(operation: operation)
        )
        if let enabledIf {
            observe(isolation: isolation, enabledIf: enabledIf)
        }
    }
}

extension AsyncAction where Input == Void, Failure == Never {
    /// Creates an inputless, nonthrowing action whose operation produces one element.
    /// - Parameters:
    ///   - isolation: The actor isolation used to consume the enablement sequence.
    ///   - enabledIf: An optional sequence that controls whether executions may start.
    ///   - operation: The nonthrowing async work that produces one element per execution.
    public convenience init<Enabled: AsyncSequence<Bool, Never> & Sendable>(
        isolation: isolated (any Actor)? = #isolation,
        enabledIf: Enabled? = Optional<AsyncStream<Bool>>.none,
        @_inheritActorContext _ operation: @escaping @isolated(any) @Sendable () async -> Element
    ) {
        self.init(
            initiallyEnabled: enabledIf == nil,
            execution: Self.makeExecution(operation: operation)
        )
        if let enabledIf {
            observe(isolation: isolation, enabledIf: enabledIf)
        }
    }
}
