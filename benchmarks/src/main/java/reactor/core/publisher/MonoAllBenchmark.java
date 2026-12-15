/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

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

@BenchmarkMode({Mode.AverageTime})
@Warmup(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
public class MonoAllBenchmark {

	@Param({"0", "10", "1000", "100000"})
	int rangeSize;

	public static void main(String[] args) throws Exception {
		reactor.core.scrabble.ShakespearePlaysScrabbleOpt
				s = new reactor.core.scrabble.ShakespearePlaysScrabbleOpt();
		s.init();
		System.out.println(s.measureThroughput());
	}

	@SuppressWarnings("unused")
	@Benchmark
	public Boolean measureThroughput() {
		return Flux.range(0, rangeSize)
			.all(i -> i < Integer.MAX_VALUE)
			.block();
	}
}
