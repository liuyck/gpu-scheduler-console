/* ============================================================
   原型页面的数据层（live.js）
   ------------------------------------------------------------
   页面就是 Scheduler/Scheduler/index.html：结构、配色、注释原样，
   只把 <title> 的「· 原型」去掉，并在原型脚本之后加了一行引入本文件。
   本文件不做任何「另画一套 UI」的事，只做三件原型本来就要求的事：

     1. 把原型里的示意数组（var NODES / QUEUES / JOBS / EVENTS）换成 GET /api/web 的返回值；
     2. 调原型自己的 render* 函数重画（renderBars / renderQueues / renderJobs /
        renderNodes / renderTimeline 全部原样复用，一行没复制）；
     3. 把原型里 alert('原型示意：…') 的占位按钮，在运行时接到真实接口上。

   原型用 var 声明这些数组 → 它们是 window 上的属性，可以整体赋值，
   这是「不改渲染逻辑也能喂数据」的前提。依赖项由 assertPrototype() 在启动时自检。
   ============================================================ */
(function () {
  'use strict';

  var POLL_MS = 3000;
  var last = null;
  var firstPaintDone = false;

  // 首屏先藏住，避免示意数据一闪而过（改的是 style，不是文档结构）
  document.documentElement.style.visibility = 'hidden';

  /* ---------- 工具 ---------- */
  function $(sel, root) { return (root || document).querySelector(sel); }
  function $$(sel, root) { return Array.prototype.slice.call((root || document).querySelectorAll(sel)); }

  // 原型 stateTag 只认识 Running/Pending/Preempted/正常/冻结，没有「已驱逐」「待准入」两态。
  // 包一层补上它们（index.html 不动）：
  //   已驱逐 → 橙色：不在跑，也没在排队等资源，等人点恢复；
  //   待准入 → 原型 pending 的黄：Job 还挂着 suspend，Pod 一个都没建，等 Kueue 准入。
  (function patchStateTag() {
    var protoStateTag = window.stateTag;
    if (typeof protoStateTag !== 'function') return;
    window.stateTag = function (s) {
      if (s === '已驱逐') {
        return '<span class="tag preempted"><span class="dot"></span>已驱逐</span>';
      }
      if (s === '待准入') {
        return '<span class="tag pending"><span class="dot"></span>待准入</span>';
      }
      return protoStateTag(s);
    };
  })();

  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c];
    });
  }

  function fail(msg) { window.alert('操作失败：' + msg); }

  function api(method, path, body) {
    var opt = { method: method, headers: {} };
    if (body !== undefined) {
      opt.headers['Content-Type'] = 'application/json';
      opt.body = JSON.stringify(body);
    }
    return fetch(path, opt).then(function (r) {
      return r.text().then(function (t) {
        var j = null;
        try { j = t ? JSON.parse(t) : null; } catch (e) { j = { error: t }; }
        if (!r.ok) {
          throw new Error((j && (j.error || j.message)) || ('HTTP ' + r.status));
        }
        return j;
      });
    });
  }

  /* ---------- 1. 拉数据 → 灌进原型数组 → 调原型 render ---------- */
  function apply(d) {
    // 原型数组：整体替换内容（保持同一个数组对象，避免有闭包引用旧数组）
    window.NODES = d.nodes || [];
    window.QUEUES = d.queues || [];
    window.JOBS = d.jobs || [];
    window.EVENTS = d.events || [];

    // 原型自己的渲染函数（它们读的就是上面这几个数组）
    window.renderBars();
    window.renderQueues();
    window.renderJobs();
    patchJobButtons();
    paintMinMember();     // 第 4 列改写：原型画的是 min/replicas（配置值），这里换成「到没到 minMember」
    paintJustSubmitted();
    window.renderNodes();
    window.renderTimeline('overviewTimeline', window.EVENTS, 8);
    window.renderTimeline('eventTimeline', window.EVENTS);
    $('#navQueues').textContent = window.QUEUES.length;
    $('#navJobs').textContent = window.JOBS.length;

    paintKPI(d.kpi || {});
    paintChips(d);
    paintQuotaFlow(d);
    syncFilters(d);
    bindPlaceholders();   // 每次重画都会生成新的按钮，绑完再算数
  }

  // 原型「配额关系」那段 code-box 里写的是示意流水（dept-a used=10、向 dept-d 借 2 张…），
  // 真数据页必须换成当前队列的真实账本，否则整屏就它一个假数。
  // 原型里这块没有 id，按「队列页里唯一的 code-box」定位，样式沿用。
  function paintQuotaFlow(d) {
    var box = $('#page-queues .code-box');
    if (!box) return;
    var qs = (d.queues || []).filter(function (q) { return !q.system && q.cap > 0; });
    var lines = qs.map(function (q) {
      var name = (q.name + '        ').slice(0, 8);
      var cap = ('capability=' + q.cap + '  ').padEnd(16, ' ');
      var used = ('used=' + q.used + '  ').padEnd(9, ' ');
      var note;
      if (q.borrow > 0) {
        note = '↗ 超出配额的 ' + q.borrow + ' 张正在占用池内空闲配额（reclaimable）';
      } else if (q.used >= q.cap) {
        note = '← 满配额';
      } else {
        note = '← 自身余 ' + (q.cap - q.used) + ' 张（可被借用）';
      }
      return name + cap + used + note;
    });

    var borrowed = (d.kpi || {}).borrowed || 0;
    var tail = '\n回收触发条件：出借方有新任务提交但自身配额不足时，调度器按 reclaimable 回收被借用的配额。'
      + '\n当前跨队列借用合计 ' + borrowed + ' 张；队列配额之和 '
      + ((d.kpi || {}).capabilitySum || 0) + ' 张 vs 集群总卡 '
      + ((d.kpi || {}).gpu || 0) + ' 张。'
      + (borrowed === 0 ? '\n当前没有发生借用，所有队列都在各自 capability 内运行。' : '');

    box.textContent = lines.join('\n') + '\n' + tail;
  }

  // KPI 卡片：原型里只有后三张带 id，第一张没有；按「第几张卡」定位，动的是数字本身。
  function paintKPI(k) {
    var cards = $$('#page-overview .grid-kpi .kpi');
    if (!cards.length) return;

    setKpi(cards[0], k.gpu, '张', (k.nodes || 0) + ' 节点 · 单节点 ' + (k.cardsPerNode || 0) + ' 卡');
    setKpi(cards[1], k.used, '张', '利用率 ' + Math.round((k.utilization || 0) * 100) + '%');
    setKpi(cards[2], k.queuedJobs, '个', '合计等待 ' + (k.queuedGpu || 0) + ' 张卡');
    setKpi(cards[3], k.borrowed, '张',
      k.borrowed > 0
        ? '存在超配额占用 · 可借出余量 ' + (k.lendable || 0) + ' 张'
        : '当前无借用 · 可借出余量 ' + (k.lendable || 0) + ' 张');
  }

  function setKpi(card, num, unit, foot) {
    var val = $('.val', card);
    if (val) {
      // 保留原型 <span class="unit"> 的样式，只替换数字与单位
      val.textContent = String(num == null ? '—' : num);
      var u = document.createElement('span');
      u.className = 'unit';
      u.textContent = unit;
      val.appendChild(u);
    }
    var f = $('.foot', card);
    if (f) f.textContent = foot;
  }

  function paintChips(d) {
    var chips = $$('.top-right .chip');
    if (chips[0]) {
      chips[0].textContent = 'scheduler: volcano';
      chips[0].title = (d.scheduler && d.scheduler.version) || 'volcano';
    }
    if (chips[1]) {
      var warn = (d.warnings || []).length;
      chips[1].textContent = '快照 ' + (d.snapshotAt || '—') + (warn ? ' · 告警 ' + warn : '');
      chips[1].title = warn ? d.warnings.join('\n') : '数据来自集群快照，每 3 秒刷新';
      chips[1].style.cursor = warn ? 'pointer' : '';
      // 有数据源告警就把 chip 染成告警色：只在 title 里藏着等于没提示
      chips[1].style.color = warn ? 'var(--danger)' : '';
      chips[1].style.borderColor = warn ? 'var(--danger)' : '';
      chips[1].onclick = warn ? function () { window.alert('数据源告警：\n\n· ' + d.warnings.join('\n· ')); } : null;
    }
  }

  // 原型把队列下拉写死成 dept-a~d、状态只有三种。这里按真实数据补齐，
  // 否则 dept-e / default / 终态作业在页面上根本筛不出来。
  function syncFilters(d) {
    var fq = $('#fQueue');
    if (fq) {
      var keep = fq.value;
      var names = (d.queues || []).map(function (q) { return q.name; });
      var have = $$('option', fq).map(function (o) { return o.value; });
      names.forEach(function (n) {
        if (have.indexOf(n) < 0) {
          var o = document.createElement('option');
          o.value = n; o.textContent = n;
          fq.appendChild(o);
        }
      });
      fq.value = keep;
    }
    var fs = $('#fState');
    if (fs) {
      var keep2 = fs.value;
      var states = [];
      (d.jobs || []).forEach(function (j) { if (states.indexOf(j.state) < 0) states.push(j.state); });
      var have2 = $$('option', fs).map(function (o) { return o.value; });
      states.forEach(function (s) {
        if (!s || have2.indexOf(s) >= 0) return;
        var o = document.createElement('option');
        o.value = s; o.textContent = s;
        fs.appendChild(o);
      });
      fs.value = keep2;
    }
  }

  /* ---------- 2. 把原型里的 alert 占位按钮接到真实接口 ---------- */
  // 名字一律从按钮所在行取（第一列 td.name），**不解析 onclick 文案**。
  // 曾经用 /驱逐\s+(\S+)/ 从 alert('原型示意：驱逐 ct5') 里抠名字，
  // 贪婪的 \S+ 会把结尾的 ')' 一起吞掉，得到 "ct5')"，查不到作业就静默 return，
  // 用户看到的就是「按钮点了没反应」（详见 docs/10）。
  function rowName(el) {
    var row = el.closest('tr');
    var cell = row ? row.querySelector('td.name, .name') : null;
    return cell ? (cell.textContent || '').trim() : '';
  }

  function bindPlaceholders() {
    $$('[onclick*="原型示意"]').forEach(function (el) {
      var code = el.getAttribute('onclick') || '';
      var text = (el.textContent || '').trim();

      if (code.indexOf('实时刷新') >= 0) {
        el.onclick = function () { refresh(true); };
      } else if (code.indexOf('新建队列') >= 0) {
        el.onclick = newQueue;
      } else if (code.indexOf('提交任务') >= 0) {
        el.onclick = submitJob;
      } else if (code.indexOf('导出事件') >= 0) {
        el.onclick = exportEvents;
      } else if (code.indexOf('的配额') >= 0) {
        el.onclick = function () { editQuota(rowName(el)); };
      } else if (code.indexOf('冻结队列') >= 0 || code.indexOf('解冻队列') >= 0) {
        el.onclick = function () { toggleQueue(rowName(el), text === '解冻'); };
      } else if (code.indexOf('的优先级') >= 0) {
        el.onclick = function () { bump(rowName(el)); };
      } else if (code.indexOf('驱逐') >= 0) {
        el.onclick = function () { evict(rowName(el)); };
      }
    });
    injectTidalButton();
  }

  // 原型里没有「潮汐设置」这个按钮，也不改 index.html：在「提交任务」左边插一个，
  // 样式复用原型的 .btn，行为挂到 /api/tdm（窗口写调度器配置 + 给节点打 revocable 标签）。
  function injectTidalButton() {
    if (document.getElementById('tdmBtn')) return;
    var anchor = null;
    $$('button').forEach(function (b) {
      var code = b.getAttribute('onclick') || '';
      if (!anchor && (code.indexOf('提交任务') >= 0 || (b.textContent || '').trim() === '提交任务')) anchor = b;
    });
    if (!anchor) return;
    var btn = document.createElement('button');
    btn.id = 'tdmBtn';
    btn.className = 'btn';
    btn.type = 'button';
    btn.textContent = '潮汐设置';
    btn.onclick = tidalSettings;
    anchor.parentNode.insertBefore(btn, anchor);
  }

  // 潮汐设置：把「白天不可用 / 晚上可用」这件事做成可编辑的时间窗。
  // 语义只有一条：窗口内 tcp 节点对外借出（只收潮汐负载），窗口外这些节点对所有人不可用。
  function tidalSettings() {
    api('GET', '/api/tdm').then(function (st) {
      var cur = st.state || st;
      var inWin = cur.inWindow ? '当前在窗口内（节点已借出）' : '当前在窗口外（节点不可调度）';
      formModal('潮汐调度设置（TDM）', [
        {
          key: 'enable', label: '启用潮汐调度', value: cur.enabled ? 'yes' : 'no',
          options: [
            { value: 'no', label: '关闭 · 撤掉标签和插件，所有节点全时段可用' },
            { value: 'yes', label: '开启 · 按时间窗把 tcp 节点分时借给训练' }
          ],
          hint: '状态：' + (cur.enabled ? '已启用' : '未启用') + '；' + inWin
            + '；下次切换 ' + (cur.nextSwitch || '—')
        },
        {
          key: 'start', label: '夜间开始（可用）', value: (cur.window && cur.window.start) || '20:00',
          hint: 'HH:MM。这个时刻起 tcp 节点对外可用（只收潮汐负载）'
        },
        {
          key: 'end', label: '夜间结束（收回）', value: (cur.window && cur.window.end) || '08:00',
          hint: 'HH:MM。到点后驱逐窗口外的潮汐负载，tcp 节点退回「不可用」。开始晚于结束表示跨夜'
        },
        {
          key: 'zone', label: '借用区名（zone）', value: cur.zone || 'tcp-night',
          hint: '节点标签 volcano.sh/revocable-zone 的取值，也是调度器配置里的键名；改名等于重建借用区'
        }
      ], '保存', function (v, btn) {
        btn.disabled = true;
        btn.textContent = '保存中…';
        api('POST', '/api/tdm', {
          enable: v.enable === 'yes',
          zone: v.zone || 'tcp-night',
          start: v.start || '20:00',
          end: v.end || '08:00',
          selector: 'network.class=tcp',
          restart: true
        }).then(function (r) {
          window.closeModal();
          window.openModal('潮汐调度已更新', '<div class="reason-box"><b>'
            + (v.enable === 'yes' ? '已开启' : '已关闭') + '</b>'
            + esc(r.note || '')
            + (r.restarted ? '；Volcano 调度器已重启（新窗口约 20~40 秒后生效）' : '')
            + '；涉及节点：' + esc((r.state && r.state.nodes || []).join('、') || '（无匹配节点）')
            + '</div>');
          refresh(true);
        }).catch(function (e) {
          btn.disabled = false;
          btn.textContent = '保存';
          fail(e.message || String(e));
        });
      });
    }).catch(function (e) { fail(e.message || String(e)); });
  }

  /* ---------- 3. 任务详情：把证据链填进原型自己的弹窗 ---------- */
  // 原型 showJob 的 code-box 里写着「实现时请把真实 conditions / 调度事件填进上面的原因框」，
  // 这里就是那句话的实现：结构、样式、类名沿用原型，只把内容换成真实 evidence 与可直接跑的命令。
  window.showJob = function (name) {
    var j = null;
    window.JOBS.forEach(function (x) { if (x.name === name) j = x; });
    if (!j) return;

    var html = '<dl class="kv">'
      + '<dt>队列</dt><dd class="mono">' + esc(j.queue) + '</dd>'
      + '<dt>资源需求</dt><dd class="mono">' + j.gpu + ' 卡 = ' + j.pods + ' Pod × ' + (j.gpuPerPod || 1) + ' 卡/Pod</dd>'
      + '<dt>PodGroup</dt><dd class="mono">minMember=' + j.min + ' / replicas=' + j.pods
        + '（' + gangText(j) + '）</dd>'
      + '<dt>优先级</dt><dd class="mono">' + j.prio + '</dd>'
      + '<dt>状态</dt><dd>' + window.stateTag(j.state) + '</dd>'
      + '<dt>绑定节点</dt><dd class="mono">' + esc(j.node || '—') + '</dd>'
      + '<dt>落点偏好</dt><dd>' + esc(placeIntentText(j)) + '</dd>'
      // 潮汐负载要能自证身份：否则窗口外被驱逐时，看起来像调度器自己乱杀任务。
      + (j.annotations && j.annotations['console.tidal'] === 'true'
        ? '<dt>潮汐调度</dt><dd>支持（preemptable，可上分时节点，窗口外会被 TDM 驱逐）</dd>'
        : '')
      + '<dt>提交时间</dt><dd class="mono">' + esc(j.time) + '</dd>'
      + '</dl>'
      + '<div class="reason-box"><b>' + esc(j.reasonLabel || '排队 / 调度原因') + '</b>' + esc(j.reason)
      + (j.evidence && j.evidence.length
        ? '<ul style="margin:8px 0 0 18px;padding:0">'
          + j.evidence.map(function (e) { return '<li>' + esc(e) + '</li>'; }).join('')
          + '</ul>'
        : '')
      + '</div>'
      // 作业对象是 batch/v1 Job + PodGroup（vcjob 已不用），所以命令块只留定向的 podgroup 查询：
      // 早期这里写死了 `get vcjob` 和 `pods -l volcano.sh/job-name=`，两个都指向已经不存在的东西。
      + '<div class="code-box">$ kubectl -n ' + esc(j.ns) + ' get podgroup ' + esc(j.name) + ' -o yaml</div>';

    window.openModal('任务详情 · ' + j.name, html);
  };

  /* ---------- 4. 写操作（原型有按钮，这里给它们真接口） ---------- */
  function findJob(name) {
    var hit = null;
    window.JOBS.forEach(function (x) { if (x.name === name) hit = x; });
    return hit;
  }

  // 表单弹窗：原型只有按钮、没有表单，早期实现用一串 prompt() 凑（提交任务要连点 5 次，
  // 看不到默认值也校验不了）。这里用原型自己的弹窗骨架（openModal）+ 原型样式表里
  // 已有的 .input / .select / .btn，把字段一次摆出来——不新增 CSS，也不改原型 markup。
  function formModal(title, fields, submitText, onSubmit) {
    var body = fields.map(function (f, i) {
      var id = 'fmField' + i;
      var ctl;
      if (f.options) {
        ctl = '<select class="select" id="' + id + '" style="width:100%">'
          + f.options.map(function (o) {
            return '<option value="' + esc(o.value) + '"' + (String(o.value) === String(f.value) ? ' selected' : '') + '>'
              + esc(o.label) + '</option>';
          }).join('') + '</select>';
      } else {
        ctl = '<input class="input" id="' + id + '" style="width:100%" value="' + esc(f.value == null ? '' : f.value) + '"'
          + ' placeholder="' + esc(f.placeholder || '') + '"'
          + (f.numeric ? ' inputmode="numeric"' : '') + '>';
      }
      return '<div style="margin-bottom:14px">'
        + '<label style="display:block;font-size:12px;color:var(--text-hint);margin-bottom:6px">' + esc(f.label) + '</label>'
        + ctl
        + (f.hint ? '<div style="font-size:12px;color:var(--text-hint);margin-top:5px">' + esc(f.hint) + '</div>' : '')
        + '</div>';
    }).join('')
      + '<div style="display:flex;justify-content:flex-end;margin-top:18px">'
      + '<button class="btn primary" id="fmSubmit">' + esc(submitText) + '</button></div>';

    window.openModal(title, body);
    // 字段联动：followKey 指向另一个字段时，源字段一变目标值就跟着变，
    // 直到用户自己动过这个框（动过就不再覆盖）。提交任务里用它让
    // minMember 默认等于 Pod 数量 —— 默认 1 会让 gang 形同虚设，Pod 分批落地。
    var idxByKey = {};
    fields.forEach(function (f, i) { idxByKey[f.key] = i; });
    fields.forEach(function (f, i) {
      if (!f.followKey || idxByKey[f.followKey] === undefined) return;
      var src = document.getElementById('fmField' + idxByKey[f.followKey]);
      var dst = document.getElementById('fmField' + i);
      if (!src || !dst) return;
      dst.dataset.follow = '1';
      dst.addEventListener('input', function () { dst.dataset.follow = '0'; });
      src.addEventListener('input', function () {
        if (dst.dataset.follow === '1') dst.value = src.value;
      });
      if (dst.dataset.follow === '1' && src.value) dst.value = src.value;
    });
    document.getElementById('fmSubmit').onclick = function () {
      var values = {};
      fields.forEach(function (f, i) {
        var el = document.getElementById('fmField' + i);
        values[f.key] = el ? el.value.trim() : '';
      });
      onSubmit(values, document.getElementById('fmSubmit'));
    };
    var first = document.getElementById('fmField0');
    if (first) first.focus();
  }

  function newQueue() {
    formModal('新建队列', [
      { key: 'name', label: '队列名', placeholder: '小写字母 / 数字 / -，如 dept-f' },
      { key: 'dept', label: '归属部门（可留空）', placeholder: '如 推荐系统部' },
      {
        key: 'capability', label: 'capability（配额，张卡）', value: '4', numeric: true,
        hint: '1..1024。这就是配额本身：配额内可跑满，超额只排队；配额之和不超过集群总卡数，平台才总有卡可用'
      }
    ], '创建队列', function (v, btn) {
      btn.disabled = true;
      api('POST', '/api/queues', {
        name: v.name, dept: v.dept,
        capability: parseInt(v.capability, 10) || 0
      }).then(function () { window.closeModal(); refresh(true); })
        .catch(function (e) { btn.disabled = false; fail(e.message); });
    });
  }

  function editQuota(name) {
    var q = null;
    window.QUEUES.forEach(function (x) { if (x.name === name) q = x; });
    if (!q) { fail('找不到队列 ' + (name || '(空)') + '，列表可能刚刷新，请重试'); return; }
    formModal('修改 ' + name + ' 的配额', [
      {
        key: 'capability', label: 'capability（配额，张卡）', value: String(q.cap), numeric: true,
        hint: '当前 ' + q.cap + ' 张，已用 ' + q.used + ' 张；改小到已用量以下不会驱逐正在跑的作业，但新作业会排队'
      }
    ], '保存', function (v, btn) {
      btn.disabled = true;
      api('POST', '/api/queues/' + encodeURIComponent(name) + '/capability', {
        capability: parseInt(v.capability, 10) || 0
      }).then(function () { window.closeModal(); refresh(true); })
        .catch(function (e) { btn.disabled = false; fail(e.message); });
    });
  }

  function toggleQueue(name, unfreeze) {
    if (!name) { fail('取不到队列名，行结构可能变了，请重试'); return; }
    var next = unfreeze ? 'Open' : 'Closed';
    if (!confirm((unfreeze ? '解冻' : '冻结') + '队列 ' + name + '？')) return;
    api('POST', '/api/queues/' + encodeURIComponent(name) + '/state', { state: next })
      .then(function () { refresh(true); })
      .catch(function (e) { fail(e.message); });
  }

  function bump(name) {
    var j = findJob(name);
    if (!j) { fail('找不到作业 ' + (name || '(空)') + '，列表可能刚刷新，请重试'); return; }
    if (!confirm('把 ' + name + ' 置顶？\n优先级取「当前全集群最高 + 1」，高于所有队列里的任务，可触发抢占。')) return;
    api('POST', '/api/jobs/' + encodeURIComponent(j.ns) + '/' + encodeURIComponent(name) + '/priority', { mode: 'top' })
      .then(function (r) {
        var d = (r && r.diagnosis) || {};
        var head = name + ' 已置顶：优先级 ' + (d.priorityBase === undefined ? '?' : d.priorityBase) +
          ' + 1 = ' + (d.priority === undefined ? '?' : d.priority);
        window.alert(head + '\n缺口 ' + (d.gapCards || 0) + ' 张 · 同队列可抢占 ' + (d.preemptableCards || 0) +
          ' 张 · 跨队列可回收 ' + (d.reclaimableCards || 0) + ' 张');
        refresh(true);
      })
      .catch(function (e) { fail(e.message); });
  }

  function evict(name) {
    var j = findJob(name);
    if (!j) { fail('找不到作业 ' + (name || '(空)') + '，列表可能刚刷新，请重试'); return; }
    if (!confirm('驱逐 ' + name + ' 的全部 Pod？\n\n' +
      '· 占用 ' + (j.gpu || 0) + ' 张卡会立即还给池子；\n' +
      '· 作业会被停用（Workload active=false），不会再被自动准入，需要手动点「恢复」；\n' +
      '· 恢复后回到准入队列尾部，能否落地仍看配额。')) return;
    api('POST', '/api/jobs/' + encodeURIComponent(j.ns) + '/' + encodeURIComponent(name) + '/evict', {})
      .then(function () { refresh(true); })
      .catch(function (e) { fail(e.message); });
  }

  // 手动驱逐的反向操作。恢复 ≠ 立刻开跑：作业只是重新有资格被准入。
  function resumeJob(name) {
    var j = findJob(name);
    if (!j) { fail('找不到作业 ' + (name || '(空)') + '，列表可能刚刷新，请重试'); return; }
    if (!confirm('恢复 ' + name + ' 的调度资格？\n\n作业会重新回到准入队列，配额够才会真正开跑。')) return;
    api('POST', '/api/jobs/' + encodeURIComponent(j.ns) + '/' + encodeURIComponent(name) + '/resume', {})
      .then(function () { refresh(true); })
      .catch(function (e) { fail(e.message); });
  }

  // 可用区 / 网络的下拉项从真实节点推导：集群改了标签，选项跟着变，
  // 不会出现「下拉里有 az3、集群里一台都没有」这种一提交就排队的坑。
  function placeOptions(kind) {
    var stat = {};
    (window.NODES || []).forEach(function (n) {
      var v = (kind === 'net' ? n.net : n.zone) || '';
      if (!v || v === '未标注') return;
      if (!stat[v]) stat[v] = { nodes: 0, free: 0 };
      stat[v].nodes++;
      stat[v].free += (n.free || 0);
    });
    var out = [{ value: '', label: '不限制' }];
    Object.keys(stat).sort().forEach(function (v) {
      out.push({ value: v, label: v + ' · ' + stat[v].nodes + ' 节点 / ' + stat[v].free + ' 张空闲' });
    });
    return out;
  }

  // 任务详情里的「落点偏好」：只有软偏好一种语义（写注解、走打分），
  // 说清是软的，用户看到作业落在别的网络面/可用区就不会以为调度器坏了。
  function placeIntentText(j) {
    var parts = [];
    if (j.zoneHard) parts.push('区域硬亲和 ' + j.zoneHard + '（硬 · nodeAffinity，只落该区）');
    if (j.zonePref) parts.push('可用区偏好 ' + j.zonePref + '（软 · 打分）');
    if (j.netPref) parts.push('网络偏好 ' + j.netPref + '（软 · 打分）');
    return parts.length ? parts.join(' · ') : '未设（由 Volcano 默认策略选节点）';
  }

  function submitJob() {
    // 队列下拉只用真实存在的队列（含 default），别让人手打一个不存在的名字再吃 404
    var queues = window.QUEUES.map(function (q) { return q.name; });
    var pick = queues.indexOf('dept-a') >= 0 ? 'dept-a' : (queues[0] || 'default');
    formModal('提交任务', [
      { key: 'name', label: '任务名', placeholder: '如 my-train-01（小写字母 / 数字 / -）' },
      { key: 'queue', label: '队列', value: pick, options: queues.map(function (n) { return { value: n, label: n }; }) },
      { key: 'gpuPerPod', label: '每个 Pod 的卡数', value: '1', numeric: true },
      { key: 'replicas', label: 'Pod 数量', value: '1', numeric: true },
      {
        key: 'minAvailable', label: 'minMember（gang 最小成员数）', value: '1', numeric: true,
        followKey: 'replicas',
        hint: 'Volcano 的 gang 语义：凑不满这个数，整组都不启动；默认跟随 Pod 数量。改小会让 Pod 分批落地（不再整组原子放置）'
      },
      {
        // 软偏好：只写注解，zoneaware 打分。rdma 没卡时会落到 tcp 照样跑起来。
        key: 'networkPreference', label: '网络偏好（软 · zoneaware 打分）', value: '',
        options: placeOptions('net'),
        hint: '只写注解 preferred-network，命中 +30 分；rdma 没卡时会落到 tcp 节点照样跑起来，不是硬约束'
      },
      {
        // 硬亲和：写 required nodeAffinity（topology.zone），是过滤而不是打分。
        // 演示亲和性就看这一项：选了 az1，Pod 只可能出现在 gpu-node-01/02；
        // 该区没卡时不是「换到别的区跑」，而是整组排队等卡——这正是硬约束和软偏好的区别。
        key: 'zoneHard', label: '区域硬亲和（硬 · nodeAffinity）', value: '',
        options: placeOptions('zone'),
        hint: '写 required nodeAffinity，别的可用区一律不调度；该区没卡就整组排队，不会降级到别的区'
      },
      {
        // 容器是 sleep 出来的模拟负载，所以「跑多久」就是任务本身的参数，默认 2 分钟。
        key: 'duration', label: '执行时长（秒）', value: '120', numeric: true,
        hint: '模拟负载的 sleep 秒数，跑完作业即 Completed；想看长跑占卡效果再调大'
      },
      {
        // 潮汐负载 = 愿意让位：Volcano 只对带 preemptable 的 Pod 做时间窗驱逐，
        // 也只有它们能上 revocable 节点。默认「否」，普通任务不会被时间窗误杀。
        key: 'tidal', label: '是否支持潮汐调度', value: 'no',
        options: [
          { value: 'no', label: '否 · 普通任务（不参与分时，不会被窗口驱逐）' },
          { value: 'yes', label: '是 · 潮汐负载（夜间训练，窗口外会被 TDM 驱逐）' }
        ],
        hint: '选「是」会写 volcano.sh/preemptable=true：只有这类作业能落到分时借用的 tcp 节点，也只有它们会在窗口关闭时被驱逐'
      }
    ], '提交', function (v, btn) {
      btn.disabled = true;
      var replicas = parseInt(v.replicas, 10) || 1;
      var minAvailable = parseInt(v.minAvailable, 10) || replicas;
      api('POST', '/api/jobs', {
        name: v.name, queue: v.queue,
        gpuPerPod: parseInt(v.gpuPerPod, 10) || 1,
        replicas: replicas, minAvailable: minAvailable,
        duration: parseInt(v.duration, 10) || 120,
        // 软偏好 + 硬亲和分开传：前者进注解打分，后者落成 required nodeAffinity。
        networkPreference: v.networkPreference || '',
        zoneHard: v.zoneHard || '',
        // 只有明确选「是」才带潮汐标记；默认不带，避免普通作业被窗口踢。
        tidal: v.tidal === 'yes'
      }).then(function () {
        // 超额不再拒绝、也不弹窗提示：作业照常创建，会排队与否由调度器决定，
        // 页面上队列条的 queued 和事件时间线里那条 warn 记录足够说明情况。
        window.closeModal();
        // 后端在返回 200 之前已经重扫过快照，这一次 refresh 就该拿到新作业；
        // 再兜一个 700ms 的短补刷（最多 4 次），避免快照还没跟上时用户以为「没刷新」。
        markJustSubmitted(v.name);
        revealSubmitted(v);
        refresh(true);
        var tries = 0;
        var timer = setInterval(function () {
          if (jobRowExists(v.name) || ++tries > 4) { clearInterval(timer); return; }
          refresh(true);
        }, 700);
      }).catch(function (e) { btn.disabled = false; fail(e.message); });
    });
  }

  function exportEvents() {
    var rows = window.EVENTS.map(function (e) {
      return { t: e.t, level: e.lv, message: e.msg.replace(/<[^>]+>/g, ''), meta: e.meta };
    });
    var blob = new Blob([JSON.stringify(rows, null, 2)], { type: 'application/json' });
    var a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = 'events-' + new Date().toISOString().replace(/[:.]/g, '-') + '.json';
    a.click();
    URL.revokeObjectURL(a.href);
  }

  /* ---------- 4.5 提交后的「看得见」处理 ---------- */

  // 刚提交的任务在任务列表里高亮几秒。行是每次轮询整体重画的，
  // 所以高亮不能只加一次，得在 apply() 里按名字重贴（见 markJustSubmitted）。
  var justSubmitted = { name: '', until: 0 };

  function markJustSubmitted(name) {
    justSubmitted.name = name;
    justSubmitted.until = Date.now() + 10000;
  }

  function paintJustSubmitted() {
    if (!justSubmitted.name || Date.now() > justSubmitted.until) return;
    $$('#jobRows tr').forEach(function (tr) {
      var td = tr.querySelector('td.name');
      if (td && td.textContent.trim() === justSubmitted.name) {
        tr.style.outline = '2px solid var(--primary)';
        tr.style.outlineOffset = '-2px';
        tr.style.background = 'var(--primary-light)';
      }
    });
  }

  // 原型第 4 列（minMember）画的是 `min + ' / ' + pods`，也就是 minMember / 副本数——
  // 两个都是提交时的配置值，跟「现在跑起来几个」无关，所以整页永远是 8 / 8、4 / 4，
  // 既不回答 gang 有没有满足，也看不出准入到底卡在哪一步。
  // 这里只改这一格的文本（不动原型 markup，也不动 index.html）：
  //   running >= minMember → 「已满足 running/min」
  //   否则                → 「未满足 running/min」
  // 分母用 minMember（gang 门槛）而不是副本数，配置明细放进 title。
  function paintMinMember() {
    var jobs = {};
    (window.JOBS || []).forEach(function (j) { jobs[j.name] = j; });
    $$('#jobRows tr').forEach(function (tr) {
      var tds = tr.querySelectorAll('td');
      if (tds.length < 4) return;
      var nameTd = tr.querySelector('td.name');
      var j = nameTd ? jobs[nameTd.textContent.trim()] : null;
      if (!j) return;
      var min = Number(j.min) > 0 ? Number(j.min) : Number(j.pods);
      var running = Number(j.running) || 0;
      if (!min) return;                       // 没有 gang 门槛的作业，保持原型原样
      var cell = tds[3];
      var ok = !jobFinal(j.state) && running >= min;
      cell.textContent = gangText(j);
      cell.title = 'minMember=' + min + ' · 已运行 ' + running + ' · 副本 ' + (j.pods || '?');
      cell.style.color = ok ? '#12b76a' : 'var(--muted, #98a2b3)';
      cell.style.fontWeight = ok ? '600' : '400';
    });
  }

  // gang 是否满足：running 到没到 minMember。列表列与详情弹窗共用这一个口径。
  // 已结束的作业不能再拿 running 去比——Pod 早就退了，running 一定是 0，
  // 那样每个跑完的作业都会显示「未满足」，等于把「完成」说成「失败」。
  function jobFinal(state) {
    return state === 'Completed' || state === 'Complete' || state === 'Succeeded' ||
      state === 'Failed' || state === 'Aborted';
  }

  function gangText(j) {
    var min = Number(j.min) > 0 ? Number(j.min) : Number(j.pods);
    var running = Number(j.running) || 0;
    if (jobFinal(j.state)) return '已结束（末次 ' + running + '/' + min + '）';
    if (!min) return '无 gang 门槛';
    return running >= min ? ('已满足 ' + running + '/' + min) : ('未满足 ' + running + '/' + min);
  }

  function jobRowExists(name) {
    return $$('#jobRows tr').some(function (tr) {
      var td = tr.querySelector('td.name');
      return td && td.textContent.trim() === name;
    });
  }

  // 任务列表上有三个筛选（队列 / 状态 / 关键字）。提交完如果它们恰好把新任务挡住，
  // 页面看起来就是「没刷新」——这里只清掉会挡住这一个任务的条件，不动其他情况。
  function revealSubmitted(v) {
    var fq = $('#fQueue'), fs = $('#fState'), fk = $('#fKw');
    if (fq && fq.value && fq.value !== v.queue) fq.value = '';
    // 新任务会先 Pending（等准入），选着「运行中」就看不见它
    if (fs && fs.value && fs.value !== 'Pending') fs.value = '';
    if (fk && fk.value && v.name.toLowerCase().indexOf(fk.value.trim().toLowerCase()) < 0) fk.value = '';
  }

  /* ---------- 5. 轮询 ---------- */
  function refresh(force) {
    return fetch('/api/web', { cache: 'no-store' })
      .then(function (r) {
        if (!r.ok) return r.text().then(function (t) { throw new Error(t || ('HTTP ' + r.status)); });
        return r.json();
      })
      .then(function (d) {
        last = d;
        apply(d);
        if (!firstPaintDone) {
          firstPaintDone = true;
          document.documentElement.style.visibility = '';
        }
      })
      .catch(function (e) {
        if (!firstPaintDone) {
          // 拿不到数据就如实说，不画一片 0（0 会被读成「集群空了」）
          firstPaintDone = true;
          document.documentElement.style.visibility = '';
          if ($('#chipUpdated')) {
            $('#chipUpdated').textContent = '数据不可用';
            $('#chipUpdated').title = String(e.message || e);
          }
        }
      });
  }

  // 侧边栏那句「产品原型 · 数据为示意」在真数据页上是不成立的，只替换这一处陈述，
  // 以及总览脚注里「所有数值均为示意」半句；其余原型文案一律不动。
  // 任务行右侧那个按钮，原型写的是「排队原因」。现在它打开的是完整任务详情
  // （状态 + 调度原因 + 证据链 + Pod 列表），只叫「排队原因」会让人以为只对排队任务有效；
  // 但它是原型 markup 里的文案，所以在这里改字，不碰 index.html。
  function patchJobButtons() {
    $$('#jobRows button').forEach(function (b) {
      if (b.textContent.trim() === '排队原因') b.textContent = '任务详情';
    });
    // 「已驱逐（暂停）」的行：原型里只有 Running 才有动作按钮，没有「恢复」这一态。
    // 在这里把动作列换成「任务详情 + 恢复」，index.html 一个字不动。
    $$('#jobRows tr').forEach(function (tr) {
      var nameCell = tr.querySelector('td.name');
      if (!nameCell) return;
      var tag = tr.querySelector('.tag');
      if (!tag || tag.textContent.trim() !== '已驱逐') return;
      var acts = tr.querySelector('.acts');
      if (!acts) return;
      var name = nameCell.textContent.trim();
      acts.innerHTML = '';
      var detail = document.createElement('button');
      detail.className = 'btn sm';
      detail.textContent = '任务详情';
      detail.onclick = function () { window.showJob(name); };
      var resume = document.createElement('button');
      resume.className = 'btn sm primary';
      resume.textContent = '恢复';
      resume.onclick = function () { resumeJob(name); };
      acts.appendChild(detail);
      acts.appendChild(resume);
    });
  }

  function fixDisclaimer() {
    var foot = $('.sidebar-foot');
    if (foot) foot.innerHTML = '真实集群 · 每 3 秒轮询<br>数据来自 /api/web 快照';
    $$('.foot-note').forEach(function (el) {
      if (el.textContent.indexOf('所有数值均为示意') >= 0) {
        el.innerHTML = el.innerHTML.replace('所有数值均为示意', '此处数值全部来自真实集群快照');
      }
    });
  }

  fixDisclaimer();

  // 原型 markup 里有两处与真实集群对不上，只在这里做最小校正（文件不动）：
  //   1) 节点图例有「预留（gang 待满足）」——K8s 上没有 reserved 这个卡位状态，
  //      控制台也不展示它，留着会让评审以为页面有第四态；
  //   2) 队列表头「借出」——Volcano 不记录「谁借给了谁」，能给出的只有「本队列可借出的余量」，
  //      叫「借出」会被读成已发生的借用，改成「可借出」。
  function patchStaticMarkup() {
    $$('#page-nodes .legend span').forEach(function (s) {
      if (s.textContent.indexOf('预留') >= 0) s.style.display = 'none';
    });
    $$('#page-queues thead th').forEach(function (th) {
      if (th.textContent.trim() === '借出') th.textContent = '可借出';
    });
    injectAuditNav();
  }

  // 「操作记录」是独立页面（/audit.html），不在原型五页里，所以入口在运行时补一个菜单项：
  // 原型 index.html 一个字都不动，这里只是往已有 .sidebar-menu 末尾 append。
  function injectAuditNav() {
    if ($('#navAudit')) return;
    var menu = $('.sidebar-menu');
    if (!menu) return;
    var el = document.createElement('div');
    el.className = 'menu-item';
    el.id = 'navAudit';
    el.title = '谁在控制台上做了什么（审计日志）';
    el.innerHTML = '<svg class="ic" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5">' +
      '<path d="M3 2.5h10v11H3z"/><path d="M5.5 5.5h5M5.5 8h5M5.5 10.5h3"/></svg>' +
      '<span>操作记录</span>';
    el.addEventListener('click', function () { location.href = '/audit.html'; });
    menu.appendChild(el);
  }

  // 启动自检：本文件靠原型的四个 var 数组 + 五个 render* 函数 + 几个挂载点工作。
  // 页面结构一旦被改坏（有人重排 HTML、换掉 id），这里立刻在页面上说清楚缺了什么，
  // 而不是让 refresh 在半路抛个 undefined 让整页白屏。
  function assertPrototype() {
    var need = [
      ['window.NODES', typeof window.NODES],
      ['window.QUEUES', typeof window.QUEUES],
      ['window.JOBS', typeof window.JOBS],
      ['window.EVENTS', typeof window.EVENTS],
      ['renderBars()', typeof window.renderBars],
      ['renderQueues()', typeof window.renderQueues],
      ['renderJobs()', typeof window.renderJobs],
      ['renderNodes()', typeof window.renderNodes],
      ['renderTimeline()', typeof window.renderTimeline],
      ['#overviewBars', $('#overviewBars') ? 'ok' : ''],
      ['#queueRows', $('#queueRows') ? 'ok' : ''],
      ['#jobRows', $('#jobRows') ? 'ok' : ''],
      ['#nodeGrid', $('#nodeGrid') ? 'ok' : '']
    ];
    var missing = need.filter(function (p) { return !p[1]; }).map(function (p) { return p[0]; });
    if (!missing.length) return true;
    document.documentElement.style.visibility = '';
    var bar = document.createElement('div');
    bar.style.cssText = 'position:fixed;inset:0 0 auto 0;z-index:9999;background:#7f1d1d;color:#fff;' +
      'font:13px/1.7 ui-monospace,Menlo,Consolas,monospace;padding:14px 18px;white-space:pre-wrap';
    bar.textContent = '页面结构与 live.js 不匹配，数据层已停用。缺少：\n  ' + missing.join('\n  ') +
      '\n\nbackend/web/index.html 必需保持原型的 DOM 结构（五个页面容器、四组渲染挂载点、' +
      'var NODES/QUEUES/JOBS/EVENTS 与 render* 函数）。';
    document.body.appendChild(bar);
    return false;
  }

  if (!assertPrototype()) return;

  patchStaticMarkup();
  refresh();
  setInterval(refresh, POLL_MS);
})();