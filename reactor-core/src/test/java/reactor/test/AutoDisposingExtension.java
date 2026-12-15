/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test;

import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.junit.jupiter.api.extension.BeforeTestExecutionCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import reactor.core.Disposable;
import reactor.core.Disposables;

/**
 * A JUnit {@link Extension} that exposes a way to automatically cleanup arbitrary
 * {@link Disposable} instances after a test, in a fluent fashion.
 *
 * @author Simon Baslé
 * @author Eric Bottard
 */
public class AutoDisposingExtension implements BeforeTestExecutionCallback, AfterTestExecutionCallback {

	private Disposable.Composite toDispose;

	@Override
	public void beforeTestExecution(ExtensionContext context) throws Exception {
		toDispose = Disposables.composite();
	}

	@Override
	public void afterTestExecution(ExtensionContext context) throws Exception {
		toDispose.dispose();
	}

	/**
	 * Register a {@link Disposable} for automatic cleanup and return it for chaining.
	 * @param disposable the resource to clean up at end of test
	 * @param <T> the type of the resource
	 * @return the resource
	 */
	public <T extends Disposable> T autoDispose(T disposable) {
		toDispose.add(disposable);
		return disposable;
	}
}