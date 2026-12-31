import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext

/**
 * Runs the test on a real dispatcher, because [runTest] skips all delays, including the ones between retries,
 * and brokers don't know anything about the virtual time.
 */
fun runIntegrationTest(block: suspend CoroutineScope.() -> Unit) = runTest {
    withContext(Dispatchers.Default) { block() }
}
