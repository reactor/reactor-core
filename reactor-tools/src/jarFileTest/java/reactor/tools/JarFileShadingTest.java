/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.tools;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.assertj.core.api.ListAssert;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * This test must be executed with Gradle because it requires a shadow JAR
 */
public class JarFileShadingTest extends AbstractJarFileTest {

	@Test
	public void testPackages() throws Exception {
		assertThatFileList(root).containsOnly(
				"reactor",
				"META-INF"
		);

		assertThatFileList(root.resolve("reactor")).containsOnly(
				"tools"
		);
	}

	@Test
	public void testMetaInf() throws Exception {
		assertThatFileList(root.resolve("META-INF")).containsOnly(
				"MANIFEST.MF",
				"LICENSE",
				"NOTICE",
				"licenses"
		);

		assertThatFileList(root.resolve("META-INF/licenses/byte-buddy")).containsOnly(
				"NOTICE",
				"ASM"
		);
	}

	@Test
	void testNoMetaInfInShaded() throws IOException {
		assertThatFileList(root.resolve("reactor/tools/shaded"))
			.containsOnly("net");
	}

	@SuppressWarnings("unchecked")
	private ListAssert<String> assertThatFileList(Path path) throws IOException {
		return (ListAssert<String>) assertThat(Files.list(path))
				.extracting(Path::getFileName)
				.extracting(Path::toString)
				.extracting(it -> it.endsWith("/") ? it.substring(0, it.length() - 1) : it);
	}

}
