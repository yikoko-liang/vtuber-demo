'use strict';

const systemText = document.getElementById('systemText');
const refreshButton = document.getElementById('refreshButton');

function renderService(service) {
  const card = document.querySelector(`[data-service="${service.id}"]`);
  if (!card) return;
  const status = card.querySelector('[data-status]');
  const label = status.querySelector('b');
  const enter = card.querySelector('[data-enter]');
  status.classList.remove('online', 'offline');
  status.classList.add(service.online ? 'online' : 'offline');
  label.textContent = service.online ? '服务在线' : '尚未启动';
  enter.href = service.url;
  enter.title = service.online ? `打开 ${service.name}` : '服务尚未启动；请运行一键启动脚本';
}

async function refreshServices() {
  refreshButton.disabled = true;
  systemText.textContent = '正在检查本地服务';
  try {
    const response = await fetch('/api/services', { cache: 'no-store' });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    const data = await response.json();
    data.services.forEach(renderService);
    const online = data.services.filter((service) => service.online).length;
    systemText.textContent = `${online}/${data.services.length} 个主播服务在线`;
  } catch (_) {
    systemText.textContent = '入口服务状态异常';
  } finally {
    refreshButton.disabled = false;
  }
}

refreshButton.addEventListener('click', refreshServices);
refreshServices();
setInterval(refreshServices, 5000);
