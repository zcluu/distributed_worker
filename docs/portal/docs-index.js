(() => {
  "use strict";

  const projectList = document.getElementById("project-list");
  const projectCount = document.getElementById("project-count");

  if (!projectList || !projectCount) {
    return;
  }

  const nodeClasses = ["node-one", "node-two", "node-three"];
  const connectorClasses = [
    "connector-one",
    "connector-two",
    "connector-three",
  ];

  function requiredText(value, fieldName) {
    if (typeof value !== "string" || value.trim() === "") {
      throw new TypeError(`项目字段 ${fieldName} 必须是非空字符串`);
    }
    return value.trim();
  }

  function optionalText(value, fallback) {
    return typeof value === "string" && value.trim() !== ""
      ? value.trim()
      : fallback;
  }

  function localProjectHref(value) {
    const href = requiredText(value, "href");
    const url = new URL(href, document.baseURI);

    if (url.origin !== document.location.origin) {
      throw new TypeError("项目 href 必须指向当前站点");
    }

    return url.href;
  }

  function fallbackMark(name) {
    return name.replace(/[^A-Za-z0-9]/g, "").slice(0, 2).toUpperCase() || "DOC";
  }

  function normalizeProject(rawProject) {
    if (!rawProject || typeof rawProject !== "object" || Array.isArray(rawProject)) {
      throw new TypeError("每个项目必须是对象");
    }

    const name = requiredText(rawProject.name, "name");
    const rawMeta = Array.isArray(rawProject.meta) ? rawProject.meta : [];
    const meta = rawMeta
      .filter((item) => typeof item === "string" && item.trim() !== "")
      .map((item) => item.trim());
    const rawVisual =
      rawProject.visual && typeof rawProject.visual === "object"
        ? rawProject.visual
        : {};
    const rawNodes = Array.isArray(rawVisual.nodes) ? rawVisual.nodes : [];
    const nodes = ["01", "02", "03"].map((fallback, index) =>
      optionalText(rawNodes[index], fallback),
    );

    return {
      name,
      href: localProjectHref(rawProject.href),
      summary: requiredText(rawProject.summary, "summary"),
      status: optionalText(rawProject.status, "文档已发布"),
      meta,
      visual: {
        mark: optionalText(rawVisual.mark, fallbackMark(name)),
        nodes,
      },
    };
  }

  function element(tagName, className, text) {
    const node = document.createElement(tagName);
    if (className) {
      node.className = className;
    }
    if (text !== undefined) {
      node.textContent = text;
    }
    return node;
  }

  function createProjectCard(project, index) {
    const summaryId = `project-summary-${index}`;
    const card = element("a", "project-card");
    card.href = project.href;
    card.setAttribute("aria-describedby", summaryId);

    const copy = element("div", "project-copy");
    const status = element("p", "project-status");
    const statusMark = element("span", "status-mark");
    statusMark.setAttribute("aria-hidden", "true");
    status.append(statusMark, document.createTextNode(project.status));

    const title = element("h3", "", project.name);
    const summary = element("p", "project-summary", project.summary);
    summary.id = summaryId;
    copy.append(status, title, summary);

    if (project.meta.length > 0) {
      copy.append(element("p", "project-meta", project.meta.join(" · ")));
    }

    const projectLink = element("span", "project-link", "查看文档");
    const linkArrow = element("span", "", "↗");
    linkArrow.setAttribute("aria-hidden", "true");
    projectLink.append(linkArrow);
    copy.append(projectLink);

    const visual = element("div", "project-visual");
    visual.setAttribute("aria-hidden", "true");
    const workerMap = element("div", "worker-map");

    project.visual.nodes.forEach((label, nodeIndex) => {
      workerMap.append(
        element("span", `worker-node ${nodeClasses[nodeIndex]}`, label),
      );
    });

    connectorClasses.forEach((className) => {
      workerMap.append(element("span", `connector ${className}`));
    });

    workerMap.append(element("span", "worker-hub", project.visual.mark));
    visual.append(workerMap);
    card.append(copy, visual);
    return card;
  }

  async function loadProjects() {
    try {
      const response = await fetch("projects.json", {
        cache: "no-store",
        headers: { Accept: "application/json" },
      });

      if (!response.ok) {
        throw new Error(`项目索引请求失败：HTTP ${response.status}`);
      }

      const data = await response.json();
      if (data.version !== 1 || !Array.isArray(data.projects)) {
        throw new TypeError("projects.json 的版本或项目列表无效");
      }

      const projects = data.projects.map(normalizeProject);
      if (projects.length === 0) {
        throw new TypeError("projects.json 至少需要包含一个项目");
      }

      const fragment = document.createDocumentFragment();
      projects.forEach((project, index) => {
        fragment.append(createProjectCard(project, index));
      });

      projectList.replaceChildren(fragment);
      projectCount.textContent = `共 ${projects.length} 个项目`;
    } catch (error) {
      console.warn("动态项目索引加载失败，已保留静态内容。", error);
    }
  }

  loadProjects();
})();
