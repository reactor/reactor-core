/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor;

import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import reactor.core.publisher.Flux;

/**
 * @author Sergei Egorov
 * @author Stephane Maldini
 */
@BenchmarkMode({Mode.AverageTime})
@Warmup(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class AssemblyTraceBenchmark {

	@Param({"10", "40", "80"})
	int stackSize;

	@Benchmark
	@Fork(jvmArgsAppend = {"-XX:-OmitStackTraceInFastThrow", "-Dreactor.trace.operatorStacktrace=true"})
	public void withTracing(Blackhole bh) {
		stack(stackSize, bh);
	}

	@Benchmark
	@Fork(jvmArgsAppend = "-Dreactor.trace.operatorStacktrace=false")
	public void withoutTracing(Blackhole bh) {
		stack(stackSize, bh);
	}

	private void stack(int i, Blackhole bh) {
		if (i == 0) {
			Object result = Flux.just(1)
			                    .map(__ -> {
				                    throw new IllegalStateException();
			                    })
			                    .share()
			                    .filter(d -> true)
			                    .doOnNext(d -> {
			                    })
			                    .map(d -> d)
			                    .materialize()
			                    .blockLast();

			bh.consume(result);
		}
		else {
			stack(i - 1, bh);
		}
	}
}
