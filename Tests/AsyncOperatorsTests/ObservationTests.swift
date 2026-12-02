import AsyncOperators
import Observation
import Synchronization
import Testing

private final class ObservableFixture: Observable, Sendable {
    private let observation = ObservationRegistrar()
    private let storage = Mutex(0)

    var count: Int {
        get {
            observation.access(self, keyPath: \.count)
            return storage.withLock { $0 }
        }
        set {
            observation.withMutation(of: self, keyPath: \.count) {
                storage.withLock { $0 = newValue }
            }
        }
    }
}

@Suite("Observable async values")
struct ObservationTests {
    @Test("Values emits the current and changed values")
    func valuesIncludesCurrentValue() async {
        let fixture = ObservableFixture()
        var iterator = fixture.values(of: \.count).makeAsyncIterator()

        let initial = await iterator.next(isolation: nil)
        #expect(initial == 0)

        fixture.count = 1
        let update = await iterator.next(isolation: nil)
        #expect(update == 1)
    }

    @Test("New values skips the current value")
    func newValuesSkipsCurrentValue() async {
        let fixture = ObservableFixture()
        var iterator = fixture.newValues(of: \.count).makeAsyncIterator()

        let mutation = Task {
            await Task.yield()
            fixture.count = 1
        }

        let update = await iterator.next(isolation: nil)
        #expect(update == 1)
        await mutation.value
    }
}

@MainActor
@Observable
private final class SignupFixture {
    var userName = ""
    var password = ""
    var confirmedPassword = ""
}

extension ObservationTests {
    @Test("MainActor observations compose with combineLatest and map")
    @MainActor
    func combinedObservedValues() async throws {
        let fixture = SignupFixture()
        let canSignup = combineLatest(
            Observations { fixture.userName },
            Observations { fixture.password },
            Observations { fixture.confirmedPassword }
        ).map { element async -> Bool in
            let (userName, password, confirmedPassword) = element
            return !userName.isEmpty && !password.isEmpty && password == confirmedPassword
        }
        var iterator = canSignup.makeAsyncIterator()
        #expect(try await iterator.next(isolation: MainActor.shared) == false)
    }
}

extension ObservationTests {
    @Test("Values and newValues expose sendable sequences to combineLatest")
    func combinedValuesHelpers() async throws {
        let fixture = ObservableFixture()
        let sequence = combineLatest(
            fixture.values(of: \.count),
            fixture.values(of: \.count),
            fixture.values(of: \.count)
        ).map { element async -> Bool in
            let (first, second, third) = element
            return first == second && second == third
        }
        var iterator = sequence.makeAsyncIterator()
        #expect(try await iterator.next() == true)

        // Also check the opaque return contract of the dropFirst wrapper.
        let _ = combineLatest(fixture.newValues(of: \.count))
    }
}
