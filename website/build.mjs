import assert from "node:assert/strict";
import { readFile, mkdir, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";

const directory = path.dirname(fileURLToPath(import.meta.url));
const output = path.resolve(directory, "../.temp/rivetmq-site");
const version = "2.2";
const site = [
  ["/", "首页", "面向 Go 后端的分布式任务队列。用 Go Worker 处理 Webhook，失败时按策略重试，保留期内可查单条任务状态。"],
  ["/quickstart/", "快速开始", "在本机投递两笔订单的 Webhook。一笔重试成功，另一笔进入死信。"],
  ["/tutorials/", "教程", "用 Go SDK 练习发布任务、竞争消费、失败重试和结果核对。"],
  ["/docs/", "文档", "按开发、部署和运维任务查阅 RivetMQ {{VERSION}} 文档。"],
  ["/releases/", "版本", "下载 RivetMQ {{VERSION}} 源码，查看运行环境和兼容性说明。"],
  ["/community/", "社区", "了解如何反馈问题、参与项目和报告安全问题。"],
];

const groups = [
  ["上手与部署", [
    ["concepts", "核心概念", "了解队列、分区、任务身份、租约和至少一次投递。"],
    ["install", "安装部署", "从源码构建节点，准备启动条件并验证服务状态。"],
    ["configuration", "配置参考", "查阅 bootstrap、节点身份、监听端点和观测配置。"],
  ]],
  ["应用开发", [
    ["sdk", "Go SDK", "用 Go 客户端连接节点、发布任务并运行消费者。"],
    ["api", "gRPC API", "查阅 Client、Admin 服务、权限与调用结果。"],
    ["delivery", "投递与重试", "理解任务生命周期、确认、死信和不确定的操作结果。"],
  ]],
  ["集群运维", [
    ["clustering", "集群架构", "理解 Meta 与 Data、Raft 副本、节点登记和副本替换。"],
    ["security", "认证与授权", "理解 TLS、节点 mTLS、API Key、角色和撤销结果。"],
    ["observability", "监控与观测", "部署观测示例，读懂健康检查、指标、日志和链路。"],
    ["maintenance", "维护与恢复", "确认容量、快照和恢复边界，规划变更前的验证。"],
    ["troubleshooting", "故障排查", "从连接错误、未就绪、积压或选主异常找到下一项检查。"],
  ]],
  ["贡献", [
    ["development", "项目开发", "准备开发环境，构建和测试代码，更新公共协议。"],
  ]],
].map(([label, items]) => [label, items.map(([slug, title, description]) => [`/docs/${slug}/`, title, description])]);

const docPages = groups.flatMap(([, items]) => items);
const pages = [...site, ...docPages];
const assets = [["/styles.css", "text/css"], ["/demo.js", "text/javascript"]];

function escapeHTML(text) {
  return text.replace(/[&<>\"]/g, character => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[character]);
}

function navigation(route) {
  return site.slice(1).map(([href, label]) => {
    const current = href === route ? ' aria-current="page"'
      : href === "/docs/" && route.startsWith(href) ? ' aria-current="location"' : "";
    return `<a href="${href}"${current}>${label}</a>`;
  }).join("\n");
}

function docsNavigation(route) {
  const current = href => href === route ? ' aria-current="page"' : "";
  const groupsHTML = groups.map(([label, items]) => `
    <p>${label}</p>
    <ul>${items.map(([href, title]) => `<li><a href="${href}"${current(href)}>${title}</a></li>`).join("")}</ul>`).join("");
  return `<nav class="doc-links" aria-label="文档章节">
    <a class="doc-overview" href="/docs/"${current("/docs/")}>文档首页</a>${groupsHTML}
  </nav>`;
}

function article(route, title, description, content) {
  const isDoc = route.startsWith("/docs/");
  const isDocChapter = isDoc && route !== "/docs/";
  const headings = [...content.matchAll(/<h2\b[^>]*\bid="([a-z][a-z0-9-]*)"[^>]*>([\s\S]*?)<\/h2>/g)];
  assert.ok(headings.length, `${route} 需要可定位的二级标题。`);
  assert.equal(headings.length, [...content.matchAll(/<h2\b/gi)].length, `${route} 所有二级标题都需要英文 id。`);

  const toc = `<nav class="toc-links" aria-label="本页目录"><ul>${headings.map(([, id, label]) =>
    `<li><a href="#${id}">${label.replace(/<[^>]+>/g, "")}</a></li>`).join("")}</ul></nav>`;
  const docNav = isDoc ? docsNavigation(route) : "";
  const chapter = docPages.findIndex(([href]) => href === route);
  const previous = isDocChapter && chapter === 0 ? site.find(([href]) => href === "/docs/") : docPages[chapter - 1];
  const next = docPages[chapter + 1];
  const neighbourLink = (page, label) => page ? `<a href="${page[0]}"><span>${label}</span>${page[1]}</a>` : "<span></span>";
  const neighbours = isDocChapter ? `<nav class="doc-neighbours" aria-label="相邻文档">${neighbourLink(previous, "上一篇")}${neighbourLink(next, "下一篇")}</nav>` : "";

  return `<main id="main" tabindex="-1" class="doc-shell ${isDoc ? "doc-with-sidebar" : "doc-single"}">
    ${isDoc ? `<aside class="doc-sidebar">${docNav}</aside><details class="doc-picker"><summary>文档章节</summary>${docNav}</details>` : ""}
    <details class="toc-picker"><summary>本页目录</summary>${toc}</details>
    <article class="reading" aria-labelledby="page-title">
      <nav class="breadcrumbs" aria-label="当前位置"><a href="/">首页</a>
        ${isDocChapter ? '<span aria-hidden="true">/</span><a href="/docs/">文档</a>' : ""}
        <span aria-hidden="true">/</span><span aria-current="page">${title}</span></nav>
      <p class="page-edition">RivetMQ {{VERSION}}</p>
      <h1 id="page-title">${title}</h1>
      <p class="page-intro">${escapeHTML(description)}</p>
      ${content}
      ${neighbours}
    </article>
    <aside class="page-toc"><p>本页目录</p>${toc}</aside>
  </main>`;
}

function sourcePath(route) {
  if (route === "/") return "index.html";
  if (route === "/docs/") return "pages/docs/index.html";
  return `pages${route.slice(0, -1)}.html`;
}

const layout = await readFile(path.join(directory, "layout.html"), "utf8");
const rendered = new Map(await Promise.all(pages.map(async ([route, title, description]) => {
  const content = (await readFile(path.join(directory, sourcePath(route)), "utf8")).replace(/^\uFEFF/, "").trim();
  assert.equal([...content.matchAll(/<h1\b/gi)].length, route === "/" ? 1 : 0, `${route} 主标题应由页面模板统一生成。`);
  const fields = {
    TITLE: route === "/" ? "RivetMQ · 分布式任务队列" : `${title} · RivetMQ`,
    DESCRIPTION: escapeHTML(description),
    SCRIPTS: content.includes("<pre><code") ? '<script src="/demo.js" defer></script>' : "",
    NAVIGATION: navigation(route),
    MAIN: route === "/" ? `<main id="main" tabindex="-1">${content}</main>` : article(route, title, description, content),
  };
  const html = layout.replace(/\{\{([A-Z]+)\}\}/g, (_, name) => {
    assert.ok(Object.hasOwn(fields, name), `未知模板字段 ${name}`);
    return fields[name].replaceAll("{{VERSION}}", version);
  });
  assert.ok(!/\{\{[A-Z]+\}\}/.test(html), `${route} 存在未替换的页面变量。`);
  return [route, html];
})));

// 构建前验证生成的所有站内链接及章节锚点。
const anchors = new Map([...rendered].map(([route, html]) => {
  const IDs = [...html.matchAll(/\sid="([^"]+)"/g)].map(([, id]) => id);
  assert.equal(new Set(IDs).size, IDs.length, `${route} 存在重复的 id。`);
  return [route, new Set(IDs)];
}));
const assetURLs = new Set(assets.map(([url]) => url));
const origin = "https://mingxiangji.cn";
for (const [route, html] of rendered) {
  for (const [, href] of html.matchAll(/\b(?:href|src)="([^"]+)"/g)) {
    const url = new URL(href, origin + route);
    if (url.origin !== origin || assetURLs.has(url.pathname)) continue;
    assert.ok(anchors.has(url.pathname), `${route} 链接目标不存在: ${href}`);
    if (url.hash) assert.ok(anchors.get(url.pathname).has(decodeURIComponent(url.hash.slice(1))), `${route} 锚点不存在: ${href}`);
  }
}

await Promise.all([...rendered].map(async ([route, html]) => {
  const target = path.join(output, route);
  await mkdir(target, { recursive: true });
  await writeFile(path.join(target, "index.html"), html);
}));
await Promise.all(assets.map(async ([url]) => writeFile(path.join(output, url), await readFile(path.join(directory, url)))));
console.log(`生成 ${rendered.size} 个页面，站内链接与锚点已验证。输出 ${output}`);

if (process.argv.includes("--serve")) {
  // 预览只提供生成出的已知页面和资源，监听本机回环地址。
  const previewFiles = new Map(assets.map(([url, type]) => [url, [url, type]]));
  for (const [route] of rendered) {
    const file = `${route}index.html`;
    previewFiles.set(route, [file, "text/html"]);
    previewFiles.set(file, [file, "text/html"]);
  }
  createServer(async (request, response) => {
    const url = request.url.split("?")[0];
    if (request.method !== "GET" && request.method !== "HEAD") {
      response.writeHead(405, { Allow: "GET, HEAD" }).end();
      return;
    }
    if (!previewFiles.has(url) && rendered.has(`${url}/`)) {
      response.writeHead(308, { Location: `${url}/` }).end();
      return;
    }
    const item = previewFiles.get(url);
    if (!item) {
      response.writeHead(404).end();
      return;
    }
    try {
      const [file, type] = item;
      const bytes = await readFile(path.join(output, file));
      response.writeHead(200, { "Content-Type": `${type}; charset=utf-8`, "Cache-Control": "no-store", "Content-Length": bytes.length });
      response.end(request.method === "GET" ? bytes : undefined);
    } catch {
      response.writeHead(500).end();
    }
  }).listen(8797, "127.0.0.1", () => console.log("本地预览 http://127.0.0.1:8797/"));
}
