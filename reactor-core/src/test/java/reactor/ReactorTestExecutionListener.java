/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor;

import org.assertj.core.presentation.Representation;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestIdentifier;
import org.junit.platform.launcher.TestPlan;

import reactor.core.publisher.Hooks;
import reactor.core.scheduler.Schedulers;
import reactor.test.AssertionsUtils;
import reactor.util.Logger;

/**
 * A custom TestExecutionListener that helps with tests in reactor:<ul>
 *     <li>resets {@link Hooks} once a test is finished, making sure no dirty state remains,</li>
 *     <li>resets {@link Schedulers} related infrastructure, making sure no dirty state remains,</li>
 *     <li>installs custom assertJ {@link Representation} for some of reactor types,</li>
 *     <li>installs a custom {@link Logger} factory <strong>very</strong> early in the suite lifecycle, so that loggers
 *     in reactor (which are typically static members initialized early) can be diverted and asserted in tests.</li>
 * </ul>
 */
public class ReactorTestExecutionListener implements TestExecutionListener {

	private static void resetHooksAndSchedulers() {
		Hooks.resetOnOperatorDebug();

		Hooks.resetOnEachOperator();
		Hooks.resetOnLastOperator();

		Hooks.resetOnErrorDropped();
		Hooks.resetOnNextDropped();

		Hooks.resetOnNextError();
		Hooks.resetOnOperatorError();

		Hooks.removeQueueWrappers();

		Hooks.disableAutomaticContextPropagation();

		Schedulers.resetOnHandleError();
		Schedulers.resetFactory();
		Schedulers.resetOnScheduleHooks();

		// TODO capture non-default schedulers and shutdown them
	}

	@Override
	public void executionFinished(TestIdentifier testIdentifier, TestExecutionResult testExecutionResult) {
		resetHooksAndSchedulers();
	}
}
