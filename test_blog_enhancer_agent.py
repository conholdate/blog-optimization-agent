import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

# blog_optimizer_agent.py reads its keys and endpoints at import time (and loads
# .env without overriding variables that are already set). Set the same fake
# values as test_blog_optimizer_agent.py, so real keys from a local .env are
# never used and the result doesn't depend on which test module loads first.
os.environ["PROFESSIONALIZE_API_KEY_OPTIMIZER"] = "test-key"
os.environ["AGENT_METRICS_API_KEY"] = "test-metrics-key"
os.environ["BLOGS_TEAM_TOKEN"] = "test-blogs-team-token"
os.environ["BLOGS_TEAM_WEB_APP_URL"] = "https://example.com/blogs-team-web-app"
os.environ["BLOG_OPTIMIZATION_LOG_WEB_APP_URL"] = "https://example.com/optimization-log-web-app"
os.environ["BLOG_OPTIMIZATION_LOG_WEB_APP_SECRET"] = "test-optimization-log-secret"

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

    def _run(self, tmp, csv_path, rewrite_fn, dry_run=False, extra_args=()):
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
                                + (["--dry-run"] if dry_run else []) + list(extra_args))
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


CROP_POST = """---
title: "Crop Image in Java. Crop Photo Online"
description: "Crop images with Java."
date: Thu, 27 Oct 2022 18:00:07 +0000
lastmod: 2022-10-27
url: /imaging/crop-image-in-java/
---
On a daily basis we capture images. In this article we show how to crop an image.

*   [Image Crop API](#Image-Crop-API)
*   [Crop Image using Java](#Crop-Image-using-Java)

## Image Crop API {#Image-Crop-API}

Use `ImagingApi` with `createCroppedImage`.

## Crop Image using Java {#Crop-Image-using-Java}

```
ImagingApi api = new ImagingApi(clientSecret, clientId);
api.createCroppedImage(new CreateCroppedImageRequest(stream, 30, 40, 100, 150, "png", null));
```
"""


class QualityTests(unittest.TestCase):
    """Problems seen in the first real dry run (crop-image-in-java, image-pdf-to-searchable-pdf)."""

    def test_keyword_stuffing_and_meta_headings_are_caught(self):
        bad = CROP_POST.replace(
            'title: "Crop Image in Java. Crop Photo Online"',
            'title: "crop image java – Crop Image in Java. Crop Photo Online"',
        ).replace(
            "*   [Image Crop API]", "## crop image java\n\n*   [Image Crop API]"
        ).replace(
            "## Crop Image using Java {#Crop-Image-using-Java}",
            "### Missing procedural details\nAuthenticate first, then send the request.\n\n"
            "## Crop Image using Java {#Crop-Image-using-Java}",
        )
        problems = "\n".join(agent.quality_problems(CROP_POST, bad))
        self.assertIn("title starts in lowercase", problems)
        self.assertIn("all lowercase", problems)
        self.assertIn("no new content of its own", problems)  # heading placed on top of the existing TOC
        self.assertIn("describes the edit", problems)

    def test_invented_identifiers_and_versions_are_caught(self):
        bad = CROP_POST.replace(
            "## Crop Image using Java",
            "## How Cropping Works\n\nCall `putSearchableDocument` on .NET 6.0 and set `preserveMetadata`.\n\n"
            "## Crop Image using Java",
        )
        problems = "\n".join(agent.quality_problems(CROP_POST, bad))
        self.assertIn("putSearchableDocument", problems)
        self.assertIn("preserveMetadata", problems)
        self.assertIn("6.0", problems)

    def test_good_rewrite_passes(self):
        good = CROP_POST.replace(
            'title: "Crop Image in Java. Crop Photo Online"', 'title: "Crop an Image in Java | Crop Photos Online"'
        ).replace(
            "## Image Crop API {#Image-Crop-API}",
            "## How to Crop an Image in Java\n\nCreate an `ImagingApi` client, then call `createCroppedImage` "
            "with the crop rectangle and output format.\n\n## Image Crop API {#Image-Crop-API}",
        )
        self.assertEqual(agent.quality_problems(CROP_POST, good), [])

    def test_code_is_shown_to_the_model_as_read_only_reference(self):
        _, _, body = agent.split_front_matter(CROP_POST)
        masked, originals = agent.mask_protected(body)
        prompt = agent.build_rewrite_prompt(masked, ["Add a how-to section"], "2022-10-27", originals=originals)
        self.assertIn("createCroppedImage(new CreateCroppedImageRequest", prompt)
        self.assertIn("READ-ONLY", prompt)
        self.assertNotIn("```", prompt.split("ORIGINAL POST:")[1])  # the post itself stays masked

    def test_rejected_rewrite_is_retried_with_feedback(self):
        with tempfile.TemporaryDirectory() as tmp:
            md, csv_path = EndToEndTests()._setup_repo(tmp)
            prompts = []

            def first_bad_then_good(prompt):
                prompts.append(prompt)
                post = EndToEndTests._masked_post(prompt)
                if len(prompts) == 1:
                    return post.replace("## Installation", "## prerequisites\n\n- .NET 6.0\n\n## Installation")
                return post.replace("## Installation", "## Prerequisites\n\n- A supported .NET version\n\n## Installation")

            stats = EndToEndTests()._run(tmp, csv_path, first_bad_then_good)
            self.assertEqual(stats["applied"], 1)
            self.assertEqual(len(prompts), 2)
            self.assertIn("PREVIOUS ATTEMPT WAS REJECTED", prompts[1])
            self.assertIn("6.0", prompts[1])
            self.assertIn("## Prerequisites", md.read_text(encoding="utf-8"))


class DailyLimitTests(unittest.TestCase):
    """The daily limit is shared by all brands and counts only posts actually edited."""

    POST_URLS = [f"https://blog.aspose.cloud/3d/post-{i}/" for i in range(1, 6)]

    def _setup(self, tmp, prior_rows=()):
        blog = Path(tmp) / "blog" / "content" / "Aspose.Cloud" / "3d"
        lines = ["page,Recommended Action,instructions"]
        for i, url in enumerate(self.POST_URLS, 1):
            d = blog / f"post-{i}"
            d.mkdir(parents=True)
            (d / "index.md").write_text(POST.replace("/3d/fbx-to-obj-in-csharp/", f"/3d/post-{i}/"), encoding="utf-8")
            lines.append(f'{url},,"Add a Prerequisites subsection."')
        csv_path = Path(tmp) / "aspose-cloud.csv"
        csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        # Enhancer logs of other brands (e.g. groupdocs-cloud) count toward the same limit.
        for brand, rows in prior_rows:
            log = Path(tmp) / "logs" / brand / f"blog_{brand.replace('-', '_')}_enhancer.csv"
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("url,status,applied_on\n" + "".join(f"{u},{s},{d}\n" for u, s, d in rows), encoding="utf-8")
        return csv_path

    def _run(self, tmp, csv_path, extra_args=(), rewrite=None):
        triage = json.dumps({"instructions": [
            {"index": 1, "decision": "apply", "apply_text": "Add Prerequisites", "reason": "prose"}]})
        calls = {"rewrite": 0}

        async def fake_create(**kwargs):
            if kwargs["messages"][0]["content"] == agent.TRIAGE_SYSTEM:
                return fake_response(triage)
            calls["rewrite"] += 1
            post = EndToEndTests._masked_post(kwargs["messages"][1]["content"])
            return fake_response(rewrite(post) if rewrite else post.replace(
                "## Installation", "## Prerequisites\n\n- .NET 6\n\n## Installation"))

        args = agent.parse_args(["--sourcepath", str(Path(tmp) / "blog"), "--brand", "aspose-cloud", *extra_args])
        brand_cfg = dict(opt.BRAND_CONFIG["aspose-cloud"], csv_file=str(csv_path))
        with patch.object(opt, "LOG_DIR", str(Path(tmp) / "logs")), \
             patch.dict(opt.BRAND_CONFIG, {"aspose-cloud": brand_cfg}), \
             patch.object(opt, "send_to_google_sheet"), \
             patch.object(opt.client.chat.completions, "create", new=AsyncMock(side_effect=fake_create)):
            stats = asyncio.run(agent.main(args))
        return stats, calls

    def test_default_limit_is_three(self):
        self.assertEqual(agent.parse_args(["--sourcepath", "x", "--brand", "aspose"]).daily_limit, 3)
        with tempfile.TemporaryDirectory() as tmp:
            stats, _ = self._run(tmp, self._setup(tmp))
            self.assertEqual(stats["applied"], 3)
            self.assertEqual(agent.count_applied_today(str(Path(tmp) / "logs")), 3)
            # A later run the same day (another brand job, or a re-run) edits nothing more.
            stats, calls = self._run(tmp, Path(tmp) / "aspose-cloud.csv")
            self.assertEqual(stats["applied"], 0)
            self.assertEqual(calls["rewrite"], 0)

    def test_limit_is_shared_with_other_brands_and_ignores_other_days(self):
        today = agent.utc_today()
        prior = [("groupdocs-cloud", [("https://blog.groupdocs.cloud/a/", "applied", today),
                                      ("https://blog.groupdocs.cloud/b/", "nothing_applicable", today),
                                      ("https://blog.groupdocs.cloud/c/", "applied", "2020-01-01")])]
        with tempfile.TemporaryDirectory() as tmp:
            stats, _ = self._run(tmp, self._setup(tmp, prior))
            self.assertEqual(stats["applied"], 2)  # 3 - 1 already used today by another brand

    def test_manual_override(self):
        with tempfile.TemporaryDirectory() as tmp:
            stats, _ = self._run(tmp, self._setup(tmp), ["--daily-limit", "5"])
            self.assertEqual(stats["applied"], 5)
        with tempfile.TemporaryDirectory() as tmp:
            stats, _ = self._run(tmp, self._setup(tmp), ["--daily-limit", "1"])
            self.assertEqual(stats["applied"], 1)

    def test_rejections_do_not_use_the_limit_but_attempts_are_capped(self):
        def always_adds_code(post):
            return post + "\n```\nnew code\n```\n"

        with tempfile.TemporaryDirectory() as tmp:
            stats, calls = self._run(tmp, self._setup(tmp), ["--daily-limit", "1"], rewrite=always_adds_code)
            self.assertEqual(stats["applied"], 0)
            self.assertEqual(stats["rejected"], 3)  # 1 slot x 3 attempts, not all 5 rows
            self.assertEqual(calls["rewrite"], 6)  # each rejected post gets one retry
            self.assertEqual(agent.count_applied_today(str(Path(tmp) / "logs")), 0)


if __name__ == "__main__":
    unittest.main()
