/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.util.repeat;

import reactor.util.context.ContextView;

import java.time.Duration;

/**
 * An immutable {@link reactor.util.repeat.RepeatSpec.RepeatSignal} that can be used for
 * retained copies of mutable implementations.
 *
 * @author Daeho Kwon
 */
final class ImmutableRepeatSignal implements RepeatSpec.RepeatSignal {

	private final long        iteration;
	private final Long        companionValue;
	private final Duration    backoff;
	private final ContextView repeatContext;

	ImmutableRepeatSignal(long iteration,
			Long companionValue,
			Duration backoff,
			ContextView repeatContext) {
		this.iteration = iteration;
		this.companionValue = companionValue;
		this.backoff = backoff;
		this.repeatContext = repeatContext;
	}

	@Override
	public long iteration() {
		return iteration;
	}

	@Override
	public Long companionValue() {
		return companionValue;
	}

	@Override
	public Duration backoff() {
		return backoff;
	}

	@Override
	public ContextView repeatContextView() {
		return repeatContext;
	}

	@Override
	public RepeatSpec.RepeatSignal copy() {
		return this;
	}

	@Override
	public String toString() {
		return "RepeatSignal(iteration=" + iteration + ", companionValue=" + companionValue + ", backoff=" + backoff + ", context=" + repeatContext + ")";
	}
}
