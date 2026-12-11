import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

# blog_optimizer_agent.py reads its API key at import time.
os.environ.setdefault("PROFESSIONALIZE_API_KEY_OPTIMIZER", "test-key")

import blog_enhancer_agent as agent
import blog_optimizer_agent as opt


POST = """---
title: "Convert FBX to OBJ in C#"
seoTitle: "FBX to OBJ in C#"
description: "Convert FBX to OBJ."
date: Tue, 01 Mar 2022 10:00:00 +0000
lastmod: 2022-03-01
draft: false
url: /3d/fbx-to-obj-in-csharp/
author: "Someone"
categories: ["Aspose.3D Cloud"]
---

Intro paragraph with a [link](https://example.com/docs).

![diagram](images/diagram.png)

## Installation

Install the package:

```
dotnet add package Aspose.3D-Cloud


```

## Convert FBX to OBJ

{{< gist "user" "abc123" "Convert.cs" >}}

~~~
var api = new ThreeDCloudApi(id, secret);
~~~

## Conclusion

That's it.
"""


def fake_response(text, finish_reason="stop"):
    return SimpleNamespace(
        choices=[SimpleNamespace(finish_reason=finish_reason, message=SimpleNamespace(content=text))],
        usage=SimpleNamespace(total_tokens=10),
    )


class MaskingTests(unittest.TestCase):
    def test_mask_and_restore_round_trip_is_byte_exact(self):
        _, _, body = agent.split_front_matter(POST)
        masked, originals = agent.mask_protected(body)
        self.assertEqual(len(originals), 3)  # ``` block, ~~~ block, gist
        self.assertNotIn("```", masked)
        self.assertNotIn("{{<", masked)
        restored, problems = agent.restore_protected(masked, originals)
        self.assertEqual(problems, [])
        self.assertEqual(restored, body)

    def test_paired_highlight_shortcode_masked_as_one(self):
        body = "Text\n{{< highlight java >}}\nint x = 1;\n{{< /highlight >}}\nMore"
        masked, originals = agent.mask_protected(body)
        self.assertEqual(len(originals), 1)
        self.assertIn("int x = 1;", originals[0])

    def test_restore_rejects_missing_duplicate_and_reordered(self):
        originals = ["A", "B"]
        self.assertIsNone(agent.restore_protected("@@PROTECTED_1@@", originals)[0])
        self.assertIsNone(agent.restore_protected("@@PROTECTED_1@@ @@PROTECTED_1@@ @@PROTECTED_2@@", originals)[0])
        restored, problems = agent.restore_protected("@@PROTECTED_2@@\n@@PROTECTED_1@@", originals)
        self.assertIsNone(restored)
        self.assertIn("reordered", problems[0])

    def test_new_code_is_detected(self):
        self.assertTrue(agent.find_new_code("Text\n```\nnew code\n```\n"))
        self.assertTrue(agent.find_new_code('{{< gist "u" "x" >}}'))
        self.assertTrue(agent.find_new_code("<pre>code</pre>"))
        self.assertEqual(agent.find_new_code("Use the `Aspose.3D-Cloud` package."), [])


class CsvAndLogTests(unittest.TestCase):
    def test_only_rows_with_instructions_are_loaded(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "b.csv"
            path.write_text(
                "page,Recommended Action,instructions\n"
                'https://blog.aspose.cloud/a/x/,,"Do one. || Do two."\n'
                "https://blog.aspose.cloud/a/y/,TITLE_META,\n"
                'https://blog.aspose.cloud/zh/a/z/,,"Translated"\n'
                'https://other.com/a/w/,,"Other domain"\n',
                encoding="utf-8",
            )
            rows = agent.load_enhancement_rows(path, ["blog.aspose.cloud"])
        self.assertEqual(rows, [{"url": "https://blog.aspose.cloud/a/x/", "instructions": ["Do one.", "Do two."]}])

    def test_optimizer_leaves_instruction_rows_alone(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "b.csv"
            path.write_text(
                "page,Recommended Action,instructions\n"
                'https://blog.aspose.cloud/a/x/,,"Add an FAQ."\n'
                "https://blog.aspose.cloud/a/y/,TITLE_META,\n",
                encoding="utf-8",
            )
            urls = opt.extract_blog_urls_from_csv(str(path))
        self.assertEqual(urls, ["https://blog.aspose.cloud/a/y/"])

    def test_optimizer_still_reads_csv_without_instructions_column(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "b.csv"
            path.write_text("page,Recommended Action\nhttps://blog.aspose.com/a/y/,TITLE_META\n", encoding="utf-8")
            self.assertEqual(opt.extract_blog_urls_from_csv(str(path)), ["https://blog.aspose.com/a/y/"])

    def test_hash_changes_when_instructions_change(self):
        self.assertEqual(agent.instructions_hash(["a  b"]), agent.instructions_hash(["a b"]))
        self.assertNotEqual(agent.instructions_hash(["a"]), agent.instructions_hash(["a", "b"]))

    def test_triage_parsing(self):
        raw = 'Sure: {"instructions": [{"index": 1, "decision": "apply", "apply_text": "Add FAQ", "reason": "prose"},' \
              ' {"index": 2, "decision": "skip", "apply_text": "", "reason": "code"}]}'
        parsed = agent.parse_triage(raw, 2)
        self.assertEqual([p["decision"] for p in parsed], ["apply", "skip"])
        self.assertIsNone(agent.parse_triage(raw, 3))  # index missing
        self.assertIsNone(agent.parse_triage("not json", 1))


class ValidationTests(unittest.TestCase):
    def test_protected_key_and_link_changes_are_rejected(self):
        bad = POST.replace("url: /3d/fbx-to-obj-in-csharp/", "url: /3d/other/").replace(
            "[link](https://example.com/docs)", "link")
        problems = agent.validate_enhanced_post(POST, bad)
        self.assertTrue(any("url" in p for p in problems))
        self.assertTrue(any("links removed" in p for p in problems))

    def test_truncation_rejected(self):
        short = POST.split("## Installation")[0]
        self.assertTrue(any("shrank" in p for p in agent.validate_enhanced_post(POST, short)))


class EndToEndTests(unittest.TestCase):
    def _setup_repo(self, tmp):
        post_dir = Path(tmp) / "blog" / "content" / "Aspose.Cloud" / "3d" / "fbx-to-obj-in-csharp"
        post_dir.mkdir(parents=True)
        (post_dir / "index.md").write_text(POST, encoding="utf-8")
        csv_path = Path(tmp) / "aspose-cloud.csv"
        csv_path.write_text(
            "page,Recommended Action,instructions\n"
            'https://blog.aspose.cloud/3d/fbx-to-obj-in-csharp/,,'
            '"Define the variable `newFormat` before calling PostConvertByFormat. || '
            'Insert a short Prerequisites subsection before Installation listing .NET version and the NuGet package."\n',
            encoding="utf-8",
        )
        return post_dir / "index.md", csv_path

    def _run(self, tmp, csv_path, rewrite_fn, dry_run=False):
        triage = json.dumps({"instructions": [
            {"index": 1, "decision": "skip", "apply_text": "", "reason": "code only"},
            {"index": 2, "decision": "apply", "apply_text": "Add Prerequisites subsection", "reason": "prose"},
        ]})

        async def fake_create(**kwargs):
            system = kwargs["messages"][0]["content"]
            if system == agent.TRIAGE_SYSTEM:
                return fake_response(triage)
            return fake_response(rewrite_fn(kwargs["messages"][1]["content"]))

        args = agent.parse_args(["--sourcepath", str(Path(tmp) / "blog"), "--brand", "aspose-cloud"]
                                + (["--dry-run"] if dry_run else []))
        brand_cfg = dict(opt.BRAND_CONFIG["aspose-cloud"], csv_file=str(csv_path))
        with patch.object(opt, "LOG_DIR", str(Path(tmp) / "logs")), \
             patch.dict(opt.BRAND_CONFIG, {"aspose-cloud": brand_cfg}), \
             patch.object(opt, "send_to_google_sheet"), \
             patch.object(opt.client.chat.completions, "create", new=AsyncMock(side_effect=fake_create)):
            return asyncio.run(agent.main(args))

    @staticmethod
    def _masked_post(prompt):
        return prompt.split("ORIGINAL POST:\n", 1)[1].rsplit("\n\nReturn the complete", 1)[0]

    def test_applies_prose_keeps_code_and_logs_once(self):
        def good_rewrite(prompt):
            post = self._masked_post(prompt)
            return post.replace(
                "## Installation",
                "## Prerequisites\n\n- .NET 6 or later\n- NuGet package `Aspose.3D-Cloud`\n\n## Installation",
            )

        with tempfile.TemporaryDirectory() as tmp:
            md, csv_path = self._setup_repo(tmp)
            stats = self._run(tmp, csv_path, good_rewrite)
            self.assertEqual(stats["applied"], 1)
            new = md.read_text(encoding="utf-8")
            self.assertIn("## Prerequisites", new)
            # Code, shortcodes and protected keys are byte-identical.
            for segment in ("```\ndotnet add package Aspose.3D-Cloud\n\n\n```",
                            '{{< gist "user" "abc123" "Convert.cs" >}}',
                            "~~~\nvar api = new ThreeDCloudApi(id, secret);\n~~~",
                            "url: /3d/fbx-to-obj-in-csharp/"):
                self.assertIn(segment, new)
            log = (Path(tmp) / "logs" / "aspose-cloud" / "blog_aspose_cloud_enhancer.csv").read_text()
            self.assertIn("Define the variable", log)  # reported as skipped
            # Second run: same instructions are not applied again.
            stats = self._run(tmp, csv_path, good_rewrite)
            self.assertEqual(stats["already_done"], 1)
            self.assertEqual(stats["applied"], 0)

    def test_rewrite_that_adds_code_is_rejected_and_file_untouched(self):
        def sneaky_rewrite(prompt):
            post = self._masked_post(prompt)
            return post.replace("## Conclusion", "```\nstring newFormat = \"obj\";\n```\n\n## Conclusion")

        with tempfile.TemporaryDirectory() as tmp:
            md, csv_path = self._setup_repo(tmp)
            stats = self._run(tmp, csv_path, sneaky_rewrite)
            self.assertEqual(stats["rejected"], 1)
            self.assertEqual(md.read_text(encoding="utf-8"), POST)
            self.assertFalse((Path(tmp) / "logs" / "aspose-cloud" / "blog_aspose_cloud_enhancer.csv").exists())

    def test_rewrite_that_edits_code_is_rejected(self):
        def edits_code(prompt):
            # Drops a placeholder and writes the code back changed.
            post = self._masked_post(prompt)
            return post.replace("@@PROTECTED_1@@", "dotnet add package Aspose.3D-Cloud --version 99")

        with tempfile.TemporaryDirectory() as tmp:
            md, csv_path = self._setup_repo(tmp)
            stats = self._run(tmp, csv_path, edits_code)
            self.assertEqual(stats["rejected"], 1)
            self.assertEqual(md.read_text(encoding="utf-8"), POST)

    def test_dry_run_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            md, csv_path = self._setup_repo(tmp)
            stats = self._run(tmp, csv_path, lambda p: self._masked_post(p) + "\n\nExtra prose.", dry_run=True)
            self.assertEqual(stats["applied"], 1)
            self.assertEqual(md.read_text(encoding="utf-8"), POST)
            self.assertFalse((Path(tmp) / "logs" / "aspose-cloud").exists() and
                             (Path(tmp) / "logs" / "aspose-cloud" / "blog_aspose_cloud_enhancer.csv").exists())


if __name__ == "__main__":
    unittest.main()
