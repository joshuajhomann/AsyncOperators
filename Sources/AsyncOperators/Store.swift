//
//  Store.swift
//  AsyncOperators
//
//  Created by Joshua Homann on 11/28/26.
//

/// Reduces dispatched actions in order and publishes each resulting state.
public actor Store<State: Sendable, Action: Sendable> {
    /// An async reducer isolated to this store actor.
    /// An async reducer that receives this actor as an isolated parameter.
    public typealias Reducer =
        @Sendable (isolated Store<State, Action>, State, Action) async -> State

    /// Creates an independent stream that starts with the current state.
    nonisolated public var states: AsyncStream<State> {
        stateSubject.makeStream()
    }
    /// Synchronously queues an action for reduction.
    nonisolated public let dispatch: @Sendable (Action) -> Void

    nonisolated private let stateSubject: Subject<State>
    private let subscriptions = Subscriptions()

    /// Creates a store and starts reducing actions on its actor.
    /// - Parameters:
    ///   - state: The initial state published to new observers.
    ///   - reducer: The async transformation applied to each dispatched action.
    public init(
        state: State,
        reducer: @escaping Reducer
    ) {
        let (output, input) = AsyncStream<Action>.makeStream(bufferingPolicy: .unbounded)
        dispatch = { input.yield($0) }
        stateSubject = Subject(state)
        subscriptions +=
            output
            .forEach(isolation: nil, referencing: self) { [stateSubject] store, action in
                stateSubject.value = await reducer(store, stateSubject.value, action)
            }
        subscriptions.onCancel(perform: input.finish)
    }
}

/// Reduces actions on the global actor that isolated its initializer.
///
/// Use this store when an existing global actor should own reducer execution,
/// such as a global actor backed by a serial `DispatchQueue` executor.
public final class ClassStore<State: Sendable, Action: Sendable> {
    /// An async reducer executed on the global actor that called the initializer.
    public typealias Reducer = (State, Action) async -> State

    /// A stream that starts with the current state and then publishes updates.
    public var states: AsyncStream<State> {
        stateSubject.makeStream()
    }
    /// Synchronously queues an action for reduction.
    nonisolated public let dispatch: @Sendable (Action) -> Void

    nonisolated private let stateSubject: Subject<State>
    private let subscriptions = Subscriptions()

    /// Creates a store whose reducer inherits the caller's global actor.
    /// - Parameters:
    ///   - state: The initial state published to new observers.
    ///   - reducer: The async transformation applied to each dispatched action.
    public init(
        state: State,
        reducer: @escaping Reducer
    ) {
        let (output, input) = AsyncStream<Action>.makeStream(bufferingPolicy: .unbounded)
        dispatch = { input.yield($0) }
        stateSubject = Subject(state)
        subscriptions +=
            output
            .forEach(isolation: #isolation) { [stateSubject] action in
                stateSubject.value = await reducer(stateSubject.value, action)
            }
        subscriptions.onCancel(perform: input.finish)
    }
}
