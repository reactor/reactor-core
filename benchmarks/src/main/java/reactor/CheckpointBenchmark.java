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
import org.openjdk.jmh.annotations.Warmup;
import reactor.core.publisher.Flux;

/**
 * @author Simon Baslé
 */
public class CheckpointBenchmark {

	Flux<String> findAllUserByName(Flux<String> source) {
		return source.map(s -> { throw new IllegalStateException("boom"); })
		             .map(s -> s + "-user");
	}

	@Benchmark()
	@OutputTimeUnit(TimeUnit.MILLISECONDS)
	@Warmup(iterations = 5, time = 1)
	@Measurement(iterations = 5, time = 1)
	@Fork(1)
	@BenchmarkMode({Mode.Throughput, Mode.SampleTime})
	public void withFullCheckpoint() {
		this.findAllUserByName(Flux.just("pedro", "simon", "stephane"))
		    .transform(f -> f.filter(s -> s.startsWith("s")))
		    .transform(f -> f.elapsed())
		    .checkpoint("checkpoint description", true)
		    .subscribe(System.out::println, t -> {
		    });
	}

	@Benchmark
	@OutputTimeUnit(TimeUnit.MILLISECONDS)
	@Warmup(iterations = 5, time = 1)
	@Measurement(iterations = 5, time = 1)
	@Fork(1)
	@BenchmarkMode({Mode.Throughput, Mode.SampleTime})
	public void withLightCheckpoint() {
		this.findAllUserByName(Flux.just("pedro", "simon", "stephane"))
		    .transform(f -> f.filter(s -> s.startsWith("s")))
		    .transform(f -> f.elapsed())
		    .checkpoint("light checkpoint identifier")
		    .subscribe(System.out::println, t -> {
		    });
	}
}
