/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Simon Baslé
 */
class FuseableTest {

	@Test
	void fusionModeName_sync() {
		int mode = Fuseable.SYNC;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("SYNC");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("SYNC");
	}

	@Test
	void fusionModeName_async() {
		int mode = Fuseable.ASYNC;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("ASYNC");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("ASYNC");
	}

	@Test
	void fusionModeName_syncVariants() {
		int mode = Fuseable.SYNC | Fuseable.THREAD_BARRIER;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("SYNC+THREAD_BARRIER");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("SYNC");
	}

	@Test
	void fusionModeName_asyncVariants() {
		int mode = Fuseable.ASYNC | Fuseable.THREAD_BARRIER;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("ASYNC+THREAD_BARRIER");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("ASYNC");
	}

	@Test
	void fusionModeName_unknownThreadBarrier() {
		int mode = 10 | Fuseable.THREAD_BARRIER;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("Unknown(10)+THREAD_BARRIER");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("Unknown(10)");
	}

	@Test
	void fusionModeName_unknownNegative() {
		int mode = -2;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("Unknown(-2)");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("Unknown(-2)");
	}

	@Test
	void fusionModeName_disabled() {
		int mode = -1;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("Disabled");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("Disabled");
	}

	@Test
	void fusionModeName_noneVariants() {
		int mode = Fuseable.NONE | Fuseable.THREAD_BARRIER;
		assertThat(Fuseable.fusionModeName(mode)).isEqualTo("NONE+THREAD_BARRIER");
		assertThat(Fuseable.fusionModeName(mode, true)).isEqualTo("NONE");
	}

}