"""Validate the packaged role JVM arguments against real Java 17+."""

import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
ROLES = {
    "coordinator": "org.pangrova.server.coordinator.bootstrap.PangrovaCoordinatorMain",
    "worker": "org.pangrova.server.worker.bootstrap.PangrovaWorkerMain",
    "standalone": "org.pangrova.standalone.PangrovaStandaloneMain",
    "shuffle": "org.pangrova.shuffle.deployment.PangrovaShuffleServer",
}
JAVA = Path(os.environ["JAVA_HOME"]) / "bin/java" if os.getenv("JAVA_HOME") else Path("java")
JAVAC = JAVA.with_name("javac")
JAR = JAVA.with_name("jar")


class RoleJavaOptionsTest(unittest.TestCase):

    def test_shipped_g1_arguments_are_accepted_by_java(self):
        for role in ("coordinator", "worker"):
            with self.subTest(role=role), tempfile.TemporaryDirectory(prefix="pangrova-jvm-") as directory:
                # Use the shipped tuning, reducing heap/direct allocation only
                # to make the test host-independent. Do not start the optional
                # JMX management listener; this test starts no services.
                config = ROOT / "etc" / f"jvm-{role}.config"
                config_contents = config.read_text()
                config_contents = re.sub(r"(?m)^-Xms\d+g$", "-Xms64m", config_contents)
                config_contents = re.sub(r"(?m)^-Xmx\d+g$", "-Xmx128m", config_contents)
                config_contents = re.sub(r"(?m)^-XX:MaxDirectMemorySize=\d+g$",
                                         "-XX:MaxDirectMemorySize=64m", config_contents)
                config_contents = "\n".join(
                    line for line in config_contents.splitlines()
                    if not line.startswith("-Dcom.sun.management.jmxremote")) + "\n"
                path = Path(directory) / "jvm.config"
                path.write_text(config_contents)
                env = dict(os.environ, ROLE=role, PANGROVA_LOG_DIR=str(Path(directory) / "log files & data"),
                           PANGROVA_CONF_DIR=directory, PANGROVA_JAVA_OPTS="")
                Path(env["PANGROVA_LOG_DIR"]).mkdir()
                result = subprocess.run(
                    ["bash", "-eu", "-c",
                     'source "$1"; pangrova_java_options "" "$2" true; exec "$3" "${JAVA_OPTS[@]}" -version',
                     "_", str(ROOT / "bin" / "pangrova-java-options.sh"), str(path), str(JAVA)],
                    env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                self.assertEqual(0, result.returncode, result.stdout)
                self.assertIn("version", result.stdout)
                self.assertTrue((Path(env["PANGROVA_LOG_DIR"]) / f"gc-{role}.log").is_file())

    def test_four_packaged_launchers_preserve_file_and_argument_boundaries(self):
        with tempfile.TemporaryDirectory(prefix="pangrova role startup & ") as directory:
            home = Path(directory)
            shutil.copytree(ROOT / "bin", home / "bin")
            conf = home / "configuration files & data"
            conf.mkdir()
            log = home / "log files & data"
            (conf / "logback.xml").write_text("<configuration/>")
            for role in ROLES:
                (conf / f"{role}.yml").write_text("example: value")
            for role, main in ROLES.items():
                with self.subTest(role=role):
                    package, class_name = main.rsplit(".", 1)
                    folder = home / "classes" / role
                    folder.mkdir(parents=True)
                    source = home / f"{class_name}.java"
                    # This compiled fixture verifies the actual launcher/JVM
                    # plumbing, not the database or Native runtime.
                    source.write_text(f"""package {package};
public class {class_name} {{
    public static void main(String[] args) throws Exception {{
        if (!System.getProperty("PANGROVA_LOG_DIR").equals(System.getenv("PANGROVA_LOG_DIR"))
                || !System.getProperty("PANGROVA_ROLE").equals("{role}")
                || !System.getProperty("logback.configurationFile").equals(
                        System.getenv("PANGROVA_CONF_DIR") + "/logback.xml"))
            throw new IllegalStateException("Wrong launcher properties");
        String config = System.getenv("PANGROVA_CONF_DIR") + "/{role}.yml";
        if (args.length == 1 ? !args[0].equals(config)
                : args.length != 2 || !args[0].equals("--config") || !args[1].equals(config))
            throw new IllegalStateException("Wrong config argument");
        if (!System.getenv("EXPECTED_PROBE").equals(System.getProperty("probe.value")))
            throw new IllegalStateException("Wrong JVM config value");
        if (!"{role}".equals("shuffle")) {{
            var mine = {class_name}.class.getModule();
            if (!Object.class.getModule().isOpen("java.nio", mine)
                    || !Object.class.getModule().isOpen("sun.nio.ch", mine))
                throw new IllegalStateException("Missing required Arrow/Netty JVM arguments");
        }}
        System.out.println("role-startup:{role}");
    }}
}}
""")
                    subprocess.run([str(JAVAC), "-d", str(folder), str(source)], check=True)
                    role_lib = home / "lib" / role
                    role_lib.mkdir(parents=True)
                    jar = role_lib / "role.jar"
                    subprocess.run([str(JAR), "cf", str(jar), "-C", str(folder), "."], check=True)
                    (role_lib / "classpath.list").write_text("role.jar\n")
                    # Check the real entry point with a config file supplying
                    # one option containing spaces. Shuffle has no JVM file.

                    env = dict(os.environ, PANGROVA_HOME=str(home), PANGROVA_CONF_DIR=str(conf),
                               PANGROVA_LOG_DIR=str(log))
                    command = ["bash", str(home / "bin" / f"pangrova-{role}.sh")]
                    if role != "shuffle":
                        config_role = "coordinator" if role == "standalone" else role
                        (conf / f"jvm-{config_role}.config").write_text(
                            "-Xms32m\n-Xmx64m\n-Dprobe.value=two words\n")
                        result = subprocess.run(
                            command, env=dict(env, PANGROVA_JAVA_OPTS="", EXPECTED_PROBE="two words"),
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=True)
                        self.assertIn(f"role-startup:{role}", result.stdout)
                    result = subprocess.run(
                        command, env=dict(env, PANGROVA_JAVA_OPTS="-Xms32m -Xmx64m -Dprobe.value=foo",
                                          EXPECTED_PROBE="foo"),
                        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=True)
                    self.assertIn(f"role-startup:{role}", result.stdout)
