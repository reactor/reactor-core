/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.guide;

import java.io.PrintWriter;
import java.io.StringWriter;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Hooks;

import static org.assertj.core.api.Assertions.assertThat;

//this test is here to have a runnable demonstration of a more advanced traceback in
// debugging mode. it was put outside of reactor.core package so that the traceback shows
// more details
public class GuideDebuggingExtraTests {

	@Test
	public void debuggingActivatedWithDeepTraceback() {
		Hooks.onOperatorDebug();

		StringWriter sw = new StringWriter();
		FakeRepository.findAllUserByName(Flux.just("pedro", "simon", "stephane"))
		              .transform(FakeUtils1.applyFilters)
		              .transform(FakeUtils2.enrichUser)
		              .subscribe(System.out::println,
				              t -> t.printStackTrace(new PrintWriter(sw))
		              );

		String debugStack = sw.toString();

		assertThat(debugStack.substring(0, debugStack.indexOf("Original Stack Trace:")))
				.contains("Error has been observed at the following site(s):")
				.contains("\t*________Flux.map ⇢ at reactor.guide.FakeRepository.findAllUserByName(FakeRepository.java")
				.contains("\t|_       Flux.map ⇢ at reactor.guide.FakeRepository.findAllUserByName(FakeRepository.java")
				.contains("\t|_    Flux.filter ⇢ at reactor.guide.FakeUtils1.lambda$static$")
				.contains("\t|_ Flux.transform ⇢ at reactor.guide.GuideDebuggingExtraTests.debuggingActivatedWithDeepTraceback(GuideDebuggingExtraTests.java")
				.contains("\t|_   Flux.elapsed ⇢ at reactor.guide.FakeUtils2.lambda$static$")
				.contains("\t|_ Flux.transform ⇢ at reactor.guide.GuideDebuggingExtraTests.debuggingActivatedWithDeepTraceback(GuideDebuggingExtraTests.java");
	}
}
