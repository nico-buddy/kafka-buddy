#!/usr/bin/env node
// CI 自包含发布脚本：读取 buddy-kit.config.json，生成三家 plugin 包。
// 不依赖 buddy-kit 仓库——CI 里只 checkout 本项目即可。
// 产物：dist/plugin/<target>/

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const root = process.cwd();
const cfg = JSON.parse(fs.readFileSync(path.join(root, "buddy-kit.config.json"), "utf8"));
const outRoot = path.resolve(root, "dist", "plugin");

const TARGETS = {
  workbuddy: { manifestDir: ".codebuddy-plugin", skillPath: "skills" },
  "claude-code": { manifestDir: ".claude-plugin", skillPath: "skills" },
  cursor: { manifestDir: ".cursor-plugin", skillPath: "skills" },
  "agent-plugin": { manifestDir: "", skillPath: "skills" },
};

const SCENARIO_TEMPLATES = ["INDEX.md", "README.md"];

function copyDir(src, dst) {
  fs.mkdirSync(dst, { recursive: true });
  for (const e of fs.readdirSync(src, { withFileTypes: true })) {
    const s = path.join(src, e.name);
    const d = path.join(dst, e.name);
    if (e.isDirectory()) copyDir(s, d);
    else if (e.isFile()) {
      fs.mkdirSync(path.dirname(d), { recursive: true });
      fs.copyFileSync(s, d);
    }
  }
}

// 去掉锚点标记（base 里理论上没有，但保留处理以防万一）
function stripAnchors(text) {
  return text
    .replace(/<!--\s*@overlay:[^\n]*-->\s*/g, "")
    .replace(/<!--\s*\/overlay\s*-->\s*/g, "");
}

function buildOne(target) {
  const spec = TARGETS[target];
  const outDir = path.join(outRoot, target);
  // 用 rename 把旧产物移到系统临时目录让位（而非 rmSync）：
  // 某些环境对 fs.rmSync 有回收站包装，删目录会卡住/失败；rename 到 tmpdir 不改变
  // 「每次构建是干净目录」的语义，也不会把旧目录留在发布产物里。
  if (fs.existsSync(outDir)) {
    const stale = path.join(os.tmpdir(), `buddy-plugin-${cfg.name}-${target}-${Date.now()}`);
    try { fs.renameSync(outDir, stale); } catch { /* rename 失败则原地覆盖 */ }
  }
  fs.mkdirSync(outDir, { recursive: true });

  const skillName = cfg.playbook.skill;
  const skillDir = path.join(outDir, spec.skillPath, skillName);
  const baseDir = path.resolve(root, cfg.playbook.base);

  fs.mkdirSync(skillDir, { recursive: true });
  const skillMd = path.join(baseDir, "SKILL.md");
  if (!fs.existsSync(skillMd)) throw new Error(`找不到 ${skillMd}`);
  fs.writeFileSync(path.join(skillDir, "SKILL.md"), stripAnchors(fs.readFileSync(skillMd, "utf8")), "utf8");

  // references/ 等配套文件（排除 scenarios）
  for (const e of fs.readdirSync(baseDir, { withFileTypes: true })) {
    if (e.name === "SKILL.md" || e.name === "scenarios") continue;
    const s = path.join(baseDir, e.name);
    const d = path.join(skillDir, e.name);
    if (e.isDirectory()) copyDir(s, d);
    else if (e.isFile()) fs.copyFileSync(s, d);
  }

  // 场景模板（只白名单，用户私有场景不进包）
  const outScen = path.join(skillDir, "scenarios");
  fs.mkdirSync(outScen, { recursive: true });
  const baseScen = path.join(baseDir, "scenarios");
  for (const name of SCENARIO_TEMPLATES) {
    const s = path.join(baseScen, name);
    const d = path.join(outScen, name);
    if (fs.existsSync(s)) fs.copyFileSync(s, d);
    else if (name === "INDEX.md") {
      fs.writeFileSync(
        d,
        "# 本地场景索引\n\n| 触发条件 | 场景文件 | 说明 |\n|---|---|---|\n| （示例） | `example.md` | 换成你自己的场景 |\n",
        "utf8"
      );
    } else {
      fs.writeFileSync(d, "# 场景目录\n\n放你自己的场景文件。SKILL.md 是通用说明书，不要改。\n", "utf8");
    }
  }

  // CLI → bin/
  // 有 bundle（标准 TS 项目，CI 里 npm run bundle 生成单文件）→ 直接复制。
  // 无 bundle（如纯 .mjs 多文件项目）→ 把运行时所需文件复制进 bin/<bin>-src/，
  // 再用 wrapper 调用入口，仍能做到插件启用后命令进 PATH 即可用。
  if (cfg.cli?.bin) {
    const binDir = path.join(outDir, "bin");
    fs.mkdirSync(binDir, { recursive: true });
    if (cfg.cli.bundle) {
      const bundle = path.resolve(root, cfg.cli.bundle);
      if (!fs.existsSync(bundle)) throw new Error(`找不到 CLI bundle：${bundle}，先运行 npm run bundle`);
      fs.copyFileSync(bundle, path.join(binDir, cfg.cli.bin));
      fs.chmodSync(path.join(binDir, cfg.cli.bin), 0o755);
      // bundle 可能依赖「上一级」的资源目录（如 aliyun-sdk 用 __dirname/../apis 动态读取）。
      // 只复制 config.cli.bundleDirs 白名单里的目录，不扫描 dist/ 全部内容——
      // 否则 dist/plugin 等产物目录会被复制进 plugin 内导致无限递归。
      const bundleDir = path.dirname(bundle);
      for (const name of cfg.cli.bundleDirs ?? []) {
        const s = path.join(bundleDir, name);
        if (fs.existsSync(s)) copyDir(s, path.join(outDir, name));
      }
      fs.writeFileSync(
        path.join(binDir, `${cfg.cli.bin}.cmd`),
        `@echo off\r\nnode "%~dp0${cfg.cli.bin}" %*\r\n`,
        "utf8"
      );
    } else {
      // 无单文件 bundle：复制源码树 + wrapper。
      const srcDir = path.join(binDir, `${cfg.cli.bin}-src`);
      for (const name of ["bin", "src", "package.json"]) {
        const s = path.join(root, name);
        if (!fs.existsSync(s)) continue;
        const d = path.join(srcDir, name);
        if (fs.statSync(s).isDirectory()) copyDir(s, d);
        else {
          fs.mkdirSync(path.dirname(d), { recursive: true });
          fs.copyFileSync(s, d);
        }
      }
      const entry = ["bin", `${cfg.cli.bin}.mjs`];
      const wrapper = `#!/usr/bin/env node\nimport { spawnSync } from "node:child_process";\nimport path from "node:path";\nimport { fileURLToPath } from "node:url";\nconst here = path.dirname(fileURLToPath(import.meta.url));\nconst entry = path.join(here, "${cfg.cli.bin}-src", ${JSON.stringify(entry.join("/"))});\nconst r = spawnSync(process.execPath, [entry, ...process.argv.slice(2)], { stdio: "inherit" });\nprocess.exit(r.status ?? 1);\n`;
      fs.writeFileSync(path.join(binDir, cfg.cli.bin), wrapper, "utf8");
      fs.chmodSync(path.join(binDir, cfg.cli.bin), 0o755);
      fs.writeFileSync(
        path.join(binDir, `${cfg.cli.bin}.cmd`),
        `@echo off\r\nnode "%~dp0${cfg.cli.bin}" %*\r\n`,
        "utf8"
      );
    }
  }

  // plugin.json
  const manifest = {
    name: cfg.name,
    version: cfg.version_string ?? "0.1.0",
    description: cfg.description ?? "",
    skills: [`./${spec.skillPath}`],
  };
  if (target === "agent-plugin") {
    manifest.$schema = "https://agentplugins.dev/schema/plugin.json";
  }
  const md = spec.manifestDir ? path.join(outDir, spec.manifestDir) : outDir;
  fs.mkdirSync(md, { recursive: true });
  fs.writeFileSync(path.join(md, "plugin.json"), JSON.stringify(manifest, null, 2) + "\n", "utf8");
  fs.writeFileSync(
    path.join(md, "marketplace.json"),
    JSON.stringify(
      {
        name: `${cfg.name}-marketplace`,
        description: `${cfg.name} plugin marketplace`,
        plugins: [
          { name: cfg.name, version: cfg.version_string ?? "0.1.0", description: cfg.description ?? "", source: "./" },
        ],
      },
      null,
      2
    ) + "\n",
    "utf8"
  );

  fs.writeFileSync(
    path.join(outDir, "README.md"),
    `# ${cfg.name}\n\n${cfg.description ?? ""}\n\nCLI ${cfg.cli?.bin ?? "(none)"} 随包分发于 bin/，插件启用后直接可用。\n`,
    "utf8"
  );

  return outDir;
}

const targets = cfg.targets ?? ["workbuddy", "claude-code", "cursor"];
const made = targets.map((t) => {
  if (!(t in TARGETS)) throw new Error(`未知 target：${t}`);
  return `${t} -> ${buildOne(t)}`;
});
console.log(made.join("\n"));
