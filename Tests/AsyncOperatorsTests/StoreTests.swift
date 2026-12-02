import AsyncOperators
import Testing

@Suite("Store", .timeLimit(.minutes(1)))
struct StoreTests {
    @Test("ClassStore reducer runs on the initializer's global actor")
    @MainActor
    func classStoreUsesCallerGlobalActor() async {
        let store = ClassStore<Int, Int>(state: 0) { state, action in
            MainActor.preconditionIsolated()
            return state + action
        }
        var states = store.states.makeAsyncIterator()
        #expect(await states.next() == 0)
        store.dispatch(1)
        #expect(await states.next() == 1)
    }

    @Test("Each state access starts with the current state")
    func stateStartsWithCurrentValue() async {
        let store = Store<Int, Int>(state: 42) { _, state, action in state + action }
        var first = store.states.makeAsyncIterator()
        #expect(await first.next() == 42)
        store.dispatch(1)
        #expect(await first.next() == 43)

        var second = store.states.makeAsyncIterator()
        #expect(await second.next() == 43)
    }

    @Test("Actions are reduced in dispatch order")
    func reducesActionsInOrder() async {
        let processed = Recorder<Int>()
        let store = Store<Int, Int>(state: 0) { _, state, action in
            processed.append(action)
            return state * 10 + action
        }

        var states = store.states.makeAsyncIterator()
        #expect(await states.next() == 0)

        store.dispatch(1)
        store.dispatch(2)
        store.dispatch(3)

        var finalState: Int?
        while finalState != 123 {
            finalState = await states.next()
        }
        #expect(finalState == 123)
        #expect(processed.values == [1, 2, 3])
    }
}
