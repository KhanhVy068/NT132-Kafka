"""Offline selection tests plus opt-in docker compose config (no engine or real env)."""
import json
import os
import secrets
import subprocess
import unittest

from scripts.deployment import ROOT, selection


class Deployment(unittest.TestCase):
    def test_defaults(self):
        self.assertEqual(selection({})[:3], ("nt132-kafka-test-4b", ".env.test4b", False))
        self.assertEqual(selection({}, dashboard=False)[:3], ("nt132-kafka", ".env", False))
        vm = selection({"STACK_MODE": "distributed"})
        self.assertEqual(vm[:3], ("nt132-kafka", ".env.vm", True))
        self.assertIn("docker-compose.distributed.yml", vm[3])

    def test_invalid(self):
        for env in ({"STACK_MODE": "typo"}, {"STACK_ENV": "../.env"},
                    {"STACK_ENV": ".env.vm"}, {"COMPOSE_PROJECT_NAME": "outside"},
                    {"STACK_MODE": "distributed", "STACK_ENV": ".env.test4b"}):
            with self.assertRaises(ValueError):
                selection(env)

    @unittest.skipUnless(os.getenv("COMPOSE_CONFIG_TEST") == "1", "requires docker compose")
    def test_compose(self):
        host = "kafka-vm.invalid"
        env = {k: v for k, v in os.environ.items() if not k.startswith(("COMPOSE_", "KAFKA_", "VM_KAFKA_"))}
        for line in (ROOT/".env.example").read_text(encoding="utf8").splitlines():
            if line.endswith("_PASSWORD="):
                env[line[:-1]] = secrets.token_hex(16)
        env.update(KAFKA_ADVERTISED_HOST=host, VM_KAFKA_BOOTSTRAP=host+":9092")
        def config(directory, cmd):
            return json.loads(subprocess.check_output(
                cmd + ["config", "--format", "json"], env=env, cwd=directory, timeout=30))
        infra = config(ROOT.parent/"kafka-infrastructure", ["docker","compose","--env-file",".env.example"])
        self.assertIn("EXTERNAL://"+host+":9092", infra["services"]["kafka"]["environment"]["KAFKA_ADVERTISED_LISTENERS"])
        for mode in ("local", "distributed"):
            cmd = selection({"STACK_MODE": mode})[-1]
            cmd[cmd.index("--env-file")+1] = ".env.example"
            cfg = config(ROOT, cmd+["--profile","tools","--profile","cdc-demo"])
            services = cfg["services"]
            local = mode == "local"
            for name in ("broker", "topic-init"):
                self.assertEqual(name in services, local)
                if not local:
                    self.assertFalse(any(name in s.get("depends_on", {}) for s in services.values()))
            self.assertEqual("cdc_broker_data" in cfg["volumes"], local)
            self.assertFalse("inventory-outbox" in services)
            expected = "broker:9092" if local else host+":9092"
            for name in ("inventory","notification","payment","stock-view","cdc-consumer",
                         "cdc-adapter","uc02","flash-sale","order"):
                self.assertEqual(services[name]["environment"]["KAFKA_BOOTSTRAP_SERVERS"], expected, name)
            self.assertEqual(services["connect"]["environment"]["BOOTSTRAP_SERVERS"], expected)
