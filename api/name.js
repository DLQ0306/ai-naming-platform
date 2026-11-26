// api/name.js
// AI 起名平台后端：多模型配置表 + 一套共用调用代码 + SSE 流式输出 + Supabase 存历史
const { createClient } = require('@supabase/supabase-js');

// ---------- 模型配置表 modelConfigMap ----------
// 每个配置项：baseURL、apiKey（从环境变量读取）、model（模型 ID）
const modelConfigMap = {
  doubao: {
    label: '豆包（火山方舟）',
    baseURL: process.env.DOUBAO_BASE_URL || 'https://ark.cn-beijing.volces.com/api/v3',
    apiKey: process.env.DOUBAO_API_KEY,
    model: process.env.DOUBAO_MODEL || 'doubao-seed-2-1-lite-260915',
  },
  deepseek: {
    label: 'DeepSeek',
    baseURL: 'https://api.deepseek.com/v1',
    apiKey: process.env.DEEPSEEK_API_KEY,
    model: process.env.DEEPSEEK_MODEL || 'deepseek-chat',
  },
  qwen: {
    label: '通义千问',
    baseURL: 'https://dashscope.aliyuncs.com/compatible-mode/v1',
    apiKey: process.env.QWEN_API_KEY,
    model: process.env.QWEN_MODEL || 'qwen-plus',
  },
  kimi: {
    label: 'Kimi（月之暗面）',
    baseURL: 'https://api.moonshot.cn/v1',
    apiKey: process.env.KIMI_API_KEY,
    model: process.env.KIMI_MODEL || 'moonshot-v1-8k',
  },
};

// ---------- Supabase 客户端（可选，未配置时仅不存历史，不影响起名）----------
function getSupabase() {
  const url = process.env.SUPABASE_URL;
  const key = process.env.SUPABASE_ANON_KEY;
  if (!url || !key) return null;
  return createClient(url, key);
}

// 把一条记录写入 Supabase（失败不阻塞起名主流程）
async function saveHistory({ requirement, result, modelName }) {
  const supabase = getSupabase();
  if (!supabase) return;
  try {
    await supabase.from('name_history').insert({
      user_requirement: requirement,
      name_result: result,
      model_name: modelName,
    });
  } catch (err) {
    console.error('保存历史失败：', err.message);
  }
}

// 组装发给模型的提示词
function buildPrompt(requirement) {
  return [
    {
      role: 'system',
      content: '你是一位专业的起名顾问。请根据用户给出的需求，给出 3 组名字，并为每个名字附上简洁、得体的寓意解释。名字要贴合需求，解释要通顺。',
    },
    {
      role: 'user',
      content: `起名需求：${requirement}\n请给出 3 组名字及寓意解释。`,
    },
  ];
}

module.exports = async (req, res) => {
  // 仅处理 POST
  if (req.method !== 'POST') {
    res.status(405).json({ error: '仅支持 POST 请求' });
    return;
  }

  // 解析请求体（兼容直接传 JSON 字符串 / 已解析对象）
  let body = req.body;
  if (typeof body === 'string') {
    try { body = JSON.parse(body); } catch { body = {}; }
  }
  const requirement = (body?.requirement || '').trim();
  const modelKey = body?.model || 'doubao';

  if (!requirement) {
    res.status(400).json({ error: '请输入起名需求' });
    return;
  }

  const config = modelConfigMap[modelKey];
  if (!config) {
    res.status(400).json({ error: '不支持的模型：' + modelKey });
    return;
  }
  if (!config.apiKey) {
    res.status(500).json({ error: `尚未配置 ${config.label} 的 API Key（环境变量为空）` });
    return;
  }

  // 调用 OpenAI 兼容接口，开启流式 stream:true
  let upstream;
  try {
    upstream = await fetch(`${config.baseURL}/chat/completions`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${config.apiKey}`,
      },
      body: JSON.stringify({
        model: config.model,
        messages: buildPrompt(requirement),
        stream: true,
        thinking: { type: 'disabled' },
      }),
    });
  } catch (err) {
    res.status(502).json({ error: '模型请求发送失败：' + err.message });
    return;
  }

  if (!upstream.ok) {
    const errText = await upstream.text();
    res.status(upstream.status).json({ error: '模型返回错误：' + errText });
    return;
  }

  // 设置 SSE 响应头，逐片转发给前端
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
  });

  let fullText = '';
  const reader = upstream.body.getReader();
  const decoder = new TextDecoder('utf-8');

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    const chunk = decoder.decode(value, { stream: true });

    // 上游 SSE：每行以 data: 开头；兼容部分平台一次推多行
    for (const line of chunk.split('\n')) {
      const trimmed = line.trim();
      if (!trimmed.startsWith('data:')) continue;
      const data = trimmed.slice(5).trim();
      if (data === '[DONE]') continue;
      try {
        const json = JSON.parse(data);
        const delta = json.choices?.[0]?.delta?.content || '';
        if (delta) {
          fullText += delta;
          res.write(`data: ${JSON.stringify({ delta })}\n\n`);
        }
      } catch {
        // 忽略无法解析的分片（心跳等）
      }
    }
  }

  res.write('data: [DONE]\n\n');
  res.end();

  // 流式结束后，把完整结果存入 Supabase（不影响已返回给前端的内容）
  if (fullText) {
    await saveHistory({
      requirement,
      result: fullText,
      modelName: config.label,
    });
  }
};
