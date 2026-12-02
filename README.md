# AsyncOperators

`AsyncOperators` is a Swift 6.4 library of small `AsyncSequence` conveniences
and multicast sources. It contains the operators extracted from the Pokémon
compositional-layout project, plus `Pipe` and `Subject` from the Swift
Playgrounds implementation.

The package has no external dependencies.

```swift
import AsyncOperators
```

## Operators at a glance

| API | Purpose |
| --- | --- |
| `result()` | Wrap values in success and emit an upstream error as a final typed failure. |
| `ignoreErrors()` | Forward values and replace the first upstream error with normal completion. |
| `subscribe(_:)` | Consume a sequence with a synchronous handler. |
| `subscribe(onComplete:_:)` | Consume a sequence with a synchronous handler and report termination. |
| `subscribe(referencing:_:)` | Consume values synchronously without retaining an object. |
| `forEach(_:)` | Consume a sequence with an asynchronous handler. |
| `assign(on:to:)` | Assign tuple elements to matching writable key paths. |
| `combineLatest(_:)` | Combine any number of sequences into a flat tuple of latest values. |
| `values(of:)` | Observe an `@Observable` property, including its current value. |
| `newValues(of:)` | Observe changes to an `@Observable` property after its current value. |
| `Subscriptions` | Own and cancel a group of subscription tasks. |
| `AsyncAction` | Serialize enabled asynchronous work and aggregate its events. |
| `Store` | Reduce dispatched actions in order and publish the latest state. |
| `Pipe` | Multicast new values without replaying an earlier value. |
| `Subject` | Multicast a current value and all subsequent values. |

## `result()`

Convert a sequence into a nonthrowing sequence of
`Result<Upstream.Element, Upstream.Failure>`:

```swift
let subscription = updates.result().subscribe { result in
    switch result {
    case .success(let value): print(value)
    case .failure(let error): print(error)
    }
}
```

Each value becomes `.success`. An upstream error becomes one final `.failure`,
followed by completion. Normal completion emits no additional result. The
operator is lazy, preserves the upstream error type, and exposes `Never` as its
own failure type. If cancellation makes upstream throw, that error also becomes
`.failure`; the operator does not retry or resume iteration after an error.

## `ignoreErrors()`

Use `ignoreErrors()` to turn a throwing sequence into a sequence whose failure
type is `Never`, allowing value-only subscriptions:

```swift
combineLatest(userNames, passwords, confirmations)
    .map { userName, password, confirmation async in
        !userName.isEmpty && !password.isEmpty && password == confirmation
    }
    .ignoreErrors()
    .subscribe(canSignupPipe.send)
```

Values are forwarded lazily. The first upstream error ends the sequence normally;
iteration does not retry or resume after an error. Cancellation reaches the
upstream through the consuming task; if it throws, that error is also swallowed.

## `subscribe(_:)`

Use `subscribe` when the value handler is synchronous. It starts a task that
consumes the sequence and returns that task so the subscription can be
cancelled or awaited. The task inherits the caller's actor isolation. To await
asynchronous work for each value, use `forEach` instead.

```swift
let (events, continuation) = AsyncStream<String>.makeStream()

let subscription = events.subscribe { event in
    print("Received:", event)
}

continuation.yield("Bulbasaur")
continuation.yield("Ivysaur")
continuation.finish()

await subscription.value
```

Cancelling the returned task stops the subscription:

```swift
subscription.cancel()
```

## `subscribe(onComplete:_:)`

Use the completion overload when the sequence can throw or when the caller
needs to distinguish normal completion from cancellation. The completion
closure is called exactly once with an `AsyncSequenceCompletion` value:

- `.finished` when the sequence ends normally
- `.cancelled` when the subscription task is cancelled or its weak `referencing` object is released
- `.error(Failure)` when iteration throws the sequence's typed failure

```swift
let subscription = responses.subscribe(
    onComplete: { completion in
        switch completion {
        case .finished:
            print("All responses received")
        case .cancelled:
            print("Request cancelled")
        case .error(let error):
            print("Request failed:", error)
        }
    },
    { response in
        cache.store(response)
    }
)
```

The value and completion handlers are synchronous. Completion is reported after
the final value handler returns. `subscribe` does not await asynchronous work;
use `forEach` when each value handler needs to suspend.

## `subscribe(referencing:_:)`

This overload keeps only a weak reference to the supplied object. It is useful
for binding a long-lived sequence to an object with a shorter lifetime. When
the object is released, iteration stops and completion reports `.cancelled`.
If the iterator is suspended waiting for another element, it observes the
released object when that wait resumes.

```swift
final class PokemonViewModel {
    var latestName = ""
}

let viewModel = PokemonViewModel()

let subscription = names.subscribe(referencing: viewModel) { viewModel, name in
    viewModel.latestName = name
}
```

There is no need to write a weak capture list in the closure: the operator does
not retain `viewModel`.

## `forEach(_:)`

Use `forEach` when each value needs asynchronous work. Its handler is async: it
returns a cancellable task and awaits each handler before moving to the next
value. This keeps per-value work in sequence order:

```swift
let saveTask = responses.forEach { response in
    await cache.store(response)
}

await saveTask.value
```

The `referencing` overload holds its target weakly while allowing an asynchronous
handler. When the target is released, iteration stops and completion reports
`.cancelled`. A pending wait for the next value observes the release when it
resumes:

> **Warning:** The target is held strongly while its handler runs. If the
> handler awaits asynchronous work, that work extends the target's lifetime
> until the current iteration completes.

```swift
let task = updates.forEach(referencing: viewModel) { viewModel, update in
    await viewModel.apply(update)
}
```

## `assign(on:to:)`

`assign` maps the elements of an async tuple to writable key paths in the same
order. It supports any tuple arity using Swift parameter packs and weakly holds
the target.

```swift
final class SearchState {
    var resultCount = 0
    var status = "Idle"
}

let state = SearchState()
let (updates, continuation) = AsyncStream<(Int, String)>.makeStream()

let subscription = updates.assign(
    on: state,
    to: \SearchState.resultCount,
    \SearchState.status
)

continuation.yield((151, "Loaded"))
continuation.finish()
await subscription.value

print(state.resultCount)  // 151
print(state.status)       // Loaded
```

Every tuple element must match the value type of its corresponding key path.

## `combineLatest(_:)`

The variadic `combineLatest` accepts any number of heterogeneous async sequences.
It waits for every input's first value, then emits a flat tuple whenever an input
produces another value. Tuple elements follow the input order.

```swift
let query = Subject("Pikachu")
let page = Subject(1)
let favoritesOnly = Subject(false)
let sortOrder = Subject("name")

let filters = combineLatest(
    query.makeStream(),
    page.makeStream(),
    favoritesOnly.makeStream(),
    sortOrder.makeStream()
)

let subscription = Task {
    for try await (query, page, favoritesOnly, sortOrder) in filters {
        print(query, page, favoritesOnly, sortOrder)
    }
}

// Cancel when observation is no longer needed.
subscription.cancel()
```

Inputs and their elements must be `Sendable`. Iteration is lazy: upstream tasks
start on the first `next()`. Upstream reads pause when downstream demand is
absent; already pending reads may produce a bounded buffer of tuples.

The iterator's `next(isolation:)` preserves the consumer's actor isolation.
Upstream workers run on the concurrent executor and use isolation-aware
iteration; an upstream's own actor-isolated work still runs on its owning actor.

An input that finishes without producing a value ends the combination and
cancels its siblings. Otherwise its final value remains available until all
inputs finish. An upstream failure drops buffered tuples, throws that error
once, and cancels the other inputs. Cancelling the consuming task ends iteration;
releasing the iterator also cancels upstream work.

The result's failure type is `any Error`, supporting different upstream error
types. Use `try await` even with nonthrowing inputs. With zero inputs the result
is empty; with one input its elements are returned directly.

When importing both modules, use `AsyncOperators.combineLatest(...)` to
explicitly select this implementation for two or three inputs, where Async
Algorithms also provides fixed-arity overloads.

## `values(of:)`

`values(of:)` turns a property on a `Sendable` `Observation.Observable` object
into an async sequence. Its first element is the property's current value;
later elements are emitted when Observation detects a change. The sequence
finishes when the observed object is released. The key path must also be
`Sendable`, so actor-isolated property key paths are intentionally rejected.

```swift
import Observation
import Synchronization

final class SearchModel: Observable, Sendable {
    private let observation = ObservationRegistrar()
    private let queryStorage = Mutex("")

    var query: String {
        get {
            observation.access(self, keyPath: \.query)
            return queryStorage.withLock { $0 }
        }
        set {
            observation.withMutation(of: self, keyPath: \.query) {
                queryStorage.withLock { $0 = newValue }
            }
        }
    }
}

func observeQuery(on model: SearchModel) -> Task<Void, Never> {
    model.values(of: \.query).subscribe { query in
        print("Current query:", query)
    }
}
```

The constraints ensure the observation closure captures only values that are
safe to transfer between concurrency domains.

## `newValues(of:)`

`newValues(of:)` has the same lifetime and isolation behavior as `values(of:)`,
but drops the initial value. Use it when only changes made after subscription
matter.

```swift
func saveQueryChanges(from model: SearchModel) -> Task<Void, Never> {
    model.newValues(of: \.query).forEach { query in
        await preferences.save(query)
    }
}
```

For a model whose query is already `"Pikachu"`, `values(of:)` first emits
`"Pikachu"`; `newValues(of:)` waits for the next change.

## `Subscriptions`

`Subscriptions` owns cancellation closures for multiple tasks or resources. It
runs every stored closure when the collection is deinitialized, or immediately
when `cancelAll()` is called.

```swift
final class Coordinator {
    private let subscriptions = Subscriptions()

    func start(names: AsyncStream<String>, ids: AsyncStream<Int>) {
        subscriptions += names.subscribe { name in
            print("Name:", name)
        }

        subscriptions += ids.subscribe { id in
            print("ID:", id)
        }
    }

    func stop() {
        subscriptions.cancelAll()
    }
}
```

Register custom cleanup alongside tasks:

```swift
subscriptions.onCancel { connection.close() }
subscriptions += { cache.flush() }
```

Calling `cancelAll()` runs and removes the current closures. The collection can
then own a new set of cancellations.

## `AsyncAction`

`AsyncAction` is an async-sequence adaptation of Rx Action. A work factory
accepts an input and returns an `AsyncSequence`. Only one execution runs at a
time, and each execution may produce zero, one, or many elements.

```swift
let search = AsyncAction<String, Pokemon, SearchError> { query in
    client.search(query)  // some AsyncSequence<Pokemon, SearchError>
}

let valuesSubscription = search.values.subscribe { pokemon in
    print("Found:", pokemon)
}

let errorsSubscription = search.errors.subscribe { error in
    print("Search failed:", error)
}

search.execute("Pikachu")
```

`execute(_:)` returns `Void` and starts work immediately when the action is
enabled and idle. Results are observed through the action's sequences rather
than through a per-execution return value.

The `values` and `errors` sequences aggregate events from every invocation:

```swift
let valuesSubscription = search.values.subscribe { pokemon in
    print("Any execution produced:", pokemon)
}

let errorsSubscription = search.errors.subscribe { error in
    print("Any execution failed:", error)
}
```

Every access to `values` or `errors` creates an independent stream backed by an
internal `Pipe`. Every access to `isEnabledValues` or `isExecutingValues` creates an
independent stream backed by a `Subject`, so state observers receive the
current value immediately.

`isEnabled` and `isExecuting` return synchronous `Bool` snapshots of those
subjects. `AsyncAction` conforms to `Observable`, so SwiftUI tracks reads of
these properties directly (for example, `.disabled(!action.isEnabled)`). The
streams remain available for async consumers.

```swift
let stateSubscription = search.isExecutingValues.subscribe { isExecuting in
    print("Searching:", isExecuting)
}
```

### Single-value convenience initializers

When work produces exactly one value rather than an `AsyncSequence`, pass an
async operation. There are input-taking and inputless forms:

```swift
let fetch = AsyncAction<Int, Pokemon, SearchError> { id in
    try await client.pokemon(id: id)
}

fetch.execute(25)

let reload = AsyncAction<Void, Pokemon, SearchError> {
    try await client.reloadPokemon()
}

reload.execute()
```

When the operation cannot fail, use `Never` as the action's failure type. The
corresponding convenience initializers accept nonthrowing async operations:

```swift
let displayName = AsyncAction<Pokemon, String, Never> { pokemon in
    await formatter.displayName(for: pokemon)
}

displayName.execute(pikachu)

let cachedCount = AsyncAction<Void, Int, Never> {
    await cache.pokemonCount()
}

cachedCount.execute()
```

### External enablement

Every work-factory and single-value initializer accepts an optional `enabledIf`
sequence. Omit it to start enabled without an enablement subscription. When a
sequence is supplied, the action starts disabled and follows its latest value:

```swift
let canSearch = Subject(false)

let search = AsyncAction<String, Pokemon, SearchError>(
    enabledIf: canSearch.makeStream()
) { query in
    client.search(query)
}

let reload = AsyncAction<Void, Pokemon, SearchError>(
    enabledIf: canSearch.makeStream()
) {
    try await client.reloadPokemon()
}

canSearch.send(true)
```

The same `enabledIf` parameter is available for input-taking, inputless, throwing,
and nonthrowing operations. Each initializer also accepts an `isolation` argument
for the enablement subscription, defaulting to the caller's isolation.

Work-factory and operation closures preserve their actor isolation. Inline
closures inherit the initializer call site's actor; explicitly isolated closures
keep their own actor. Calling `execute` from another actor does not change where
those closures run. A returned sequence's iteration follows its own isolation
semantics.

Calling `execute(_:)` while externally disabled or during another execution is
a no-op. Failures from the work sequence or operation are sent directly to
`errors`.

## `Pipe`

`Pipe` is a thread-safe multicast source with passthrough behavior. Each call
to `makeStream()` creates an independent subscription. `send(_:)` forwards a
value to consumers that are currently waiting; it does not retain a value for
late or slow consumers.

```swift
let pipe = Pipe<String>()
let events = pipe.makeStream()

let subscription = events.subscribe { event in
    print("Event:", event)
}

pipe.send("appeared")
pipe.send("selected")
pipe.finish()

await subscription.value
```

Calling `finish()` permanently finishes all current streams. Streams created
afterward are already finished, and later calls to `send(_:)` are ignored.

Use a `Pipe` for events where replay would be incorrect, such as button taps or
refresh requests.

## `Subject`

`Subject` is a thread-safe current-value multicast source. Every stream starts
with the subject's current value and then receives updates. Slow consumers keep
only the newest pending value.

```swift
let isLoading = Subject(false)
let values = isLoading.makeStream()

let subscription = values.subscribe { value in
    print("Loading:", value)
}

isLoading.send(true)
isLoading.value = false  // Assigning value is equivalent to send(false).
isLoading.finish()

await subscription.value
```

The current value can be read synchronously:

```swift
print(isLoading.value)
```

As with `Pipe`, finishing is permanent. A send after `finish()` is ignored and
does not change `value`.

Use a `Subject` for state where a new consumer needs an immediate snapshot,
such as loading state, selection, or the latest model value.

## `Store`

`Store` owns a `Sendable` state value and processes dispatched actions one at a time
with an asynchronous reducer:

```swift
enum CounterAction: Sendable {
    case increment
    case decrement
}

let counter = Store(state: 0) { _, state, action in
    switch action {
    case .increment: state + 1
    case .decrement: state - 1
    }
}

let states = counter.states
var iterator = states.makeAsyncIterator()
print(await iterator.next()!) // 0, the state at subscription time

counter.dispatch(.increment)
print(await iterator.next()!) // 1
```

Each access to `states` creates a stream that immediately yields the current
state and then follows updates. `Store` is an actor, and its reducer receives
that store isolated to the actor. The reducer may suspend while processing an
action; later actions wait until it returns. Streams keep the newest state for
each consumer, so a slow consumer can skip intermediate states. `dispatch(_:)`
is synchronous and queues actions in dispatch order. Releasing the store
finishes its action queue and stops reduction.

### `ClassStore`

Use `ClassStore` when the reducer should run on a global actor. Its initializer
captures the caller's isolation, and reducer work runs there. This is useful
with a custom global actor backed by a serial `DispatchQueue`, or another
global-actor executor:

```swift
@MainActor
func makeCounter() -> ClassStore<Int, Int> {
    ClassStore(state: 0) { state, action in
        state + action
    }
}
```

Like `Store`, each `states` access starts with the current state, and dispatched
actions are reduced in order. Use `ClassStore` when the reducer belongs to an
existing global actor such as a queue-backed actor.

## Requirements

- Swift 6.4 or newer
- iOS 26, macOS 26, tvOS 26, watchOS 26, or visionOS 26

The package is a library, so it has no directly runnable executable product.
Run its test suite with:

```sh
swift test
```
