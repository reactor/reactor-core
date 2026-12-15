/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.util.context;

import java.util.NoSuchElementException;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

public class ContextViewTest {

	// == tests for default methods ==

	@Test
	public void getWithClass() {
		ContextView context = Context.of(String.class, "someString");

		assertThat(context.get(String.class)).isEqualTo("someString");
	}

	@Test
	public void getWithClassKeyButNonMatchingInstance() {
		ContextView context = Context.of(String.class, 4);

		assertThatExceptionOfType(NoSuchElementException.class)
				.isThrownBy(() -> context.get(String.class))
				.withMessage("Context does not contain a value of type java.lang.String");
	}

	@Test
	public void getOrEmptyWhenMatch() {
		ContextView context = Context.of(1, "A");

		assertThat(context.getOrEmpty(1)).hasValue("A");
	}

	@Test
	public void getOrEmptyWhenNoMatch() {
		ContextView context = Context.of(1, "A");

		assertThat(context.getOrEmpty(2)).isEmpty();
	}
}
