/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.tools.agent;

import org.junit.jupiter.api.Test;
import reactor.core.Scannable;
import reactor.core.publisher.Flux;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * This test assumes that the agent is added to the JVM as a Java Agent
 * and does not manually install it.
 */
public class ReactorDebugJavaAgentTest {

	@Test
	public void shouldAddAssemblyInfo() {
		int baseline = getBaseline();
		Flux<Integer> flux = Flux.just(1);

		assertThat(Scannable.from(flux).stepName())
				.startsWith("Flux.just ⇢ at reactor.tools.agent.ReactorDebugJavaAgentTest.shouldAddAssemblyInfo(ReactorDebugJavaAgentTest.java:" + (baseline + 1));
	}

	@Test
	public void initIsNoOp() {
		ReactorDebugAgent.init();
	}

	@Test
	public void processExistingClassesIsNoOp() {
		ReactorDebugAgent.processExistingClasses();
	}

	private static int getBaseline() {
		return new Exception().getStackTrace()[1].getLineNumber();
	}
}
