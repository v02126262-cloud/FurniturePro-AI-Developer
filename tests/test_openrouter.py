import unittest

from orchestrator.openrouter import OpenRouterFreeAdapter


class OpenRouterFreeAdapterTests(unittest.TestCase):
    def test_default_profile_is_pinned_to_a_free_model(self):
        adapter = OpenRouterFreeAdapter()
        self.assertEqual(adapter.provider_id, "openrouter")
        self.assertEqual(adapter.model_id, "nvidia/nemotron-3-ultra-550b-a55b:free")
        self.assertEqual(adapter.endpoint, "https://openrouter.ai/api/v1/chat/completions")
        self.assertEqual(adapter.api_key_env, "OPENROUTER_API_KEY")

    def test_paid_or_unmarked_model_ids_are_rejected(self):
        for model_id in ("openai/gpt-model", "nvidia/model", "nvidia/model:paid"):
            with self.subTest(model_id=model_id), self.assertRaises(ValueError):
                OpenRouterFreeAdapter(model_id=model_id)

    def test_limits_are_forwarded_to_secure_base_adapter(self):
        adapter = OpenRouterFreeAdapter(timeout_seconds=12, max_tokens=256)
        self.assertEqual(adapter.timeout_seconds, 12.0)
        self.assertEqual(adapter.max_tokens, 256)


if __name__ == "__main__":
    unittest.main()
