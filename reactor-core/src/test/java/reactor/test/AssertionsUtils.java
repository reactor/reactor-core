/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test;

import java.util.concurrent.atomic.AtomicBoolean;

import org.assertj.core.api.Assertions;
import org.assertj.core.presentation.StandardRepresentation;

import reactor.core.Fuseable;

/**
 * Utilities around assertions in core tests, eg. AssertJ configuration of representations.
 *
 * @author Simon Baslé
 */
public class AssertionsUtils {

	private static boolean assertJRepresentationInstalled;

	/**
	 * Ensure the custom Reactor-Core tests {@link StandardRepresentation} is installed.
	 */
	public static void installAssertJTestRepresentation() {
		if (!assertJRepresentationInstalled) { //lenient avoidance of reinstalling
			assertJRepresentationInstalled = true;
			Assertions.useRepresentation(REACTOR_CORE_REPRESENTATION);
		}
	}

	private static final StandardRepresentation REACTOR_CORE_REPRESENTATION = new StandardRepresentation() {
		@Override
		protected String toStringOf(AtomicBoolean atomicBoolean) {
			if (atomicBoolean instanceof MemoryUtils.Tracked) {
				return atomicBoolean.toString();
			}
			return super.toStringOf(atomicBoolean);
		}

		@Override
		protected String smartFormat(Iterable<?> iterable) {
			if (iterable instanceof Fuseable.QueueSubscription) {
				return String.valueOf(iterable);
			}
			return super.smartFormat(iterable);
		}
	};
}
