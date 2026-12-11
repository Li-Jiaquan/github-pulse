import { useEffect, useRef } from 'react';
import p5 from 'p5';

interface FlinkSieveP5Props {
  beat: number; // 0 = raw ingestion, 1 = flink bot sieve, 2 = 5-category split
  botFiltered: boolean;
  reducedMotion: boolean;
}

interface Packet {
  x: number;
  y: number;
  vx: number;
  vy: number;
  isBot: boolean;
  category: number; // 0..4
  size: number;
  seed: number;
  eventType: string;
}

const CAT_COLORS = ['#000000', '#006e2d', '#e45405', '#77767b', '#a1a1aa'];
const CAT_LABELS = ['互动', '代码', '协作', '发布', '其他'];
const HUMAN_EVENTS = ['WatchEvent', 'PushEvent', 'PullRequest', 'ForkEvent', 'ReleaseEvent'];
const BOT_EVENTS = ['ci/dependabot', 'github-actions', 'bors[bot]', 'renovate[bot]'];

export function FlinkSieveP5({ beat, botFiltered, reducedMotion }: FlinkSieveP5Props) {
  const hostRef = useRef<HTMLDivElement>(null);
  const propsRef = useRef({ beat, botFiltered, reducedMotion });

  useEffect(() => {
    propsRef.current = { beat, botFiltered, reducedMotion };
  }, [beat, botFiltered, reducedMotion]);

  useEffect(() => {
    const host = hostRef.current;
    if (!host) return;

    let isVisible = true;
    const io = new IntersectionObserver(
      (entries) => {
        isVisible = entries.some((e) => e.isIntersecting);
      },
      { threshold: 0.05 }
    );
    io.observe(host);

    const sketch = (p: p5) => {
      let width = host.clientWidth || 520;
      let height = 220;
      const packets: Packet[] = [];
      const PACKET_COUNT = 78;

      const spawnPacket = (randomX = false): Packet => {
        const isBot = Math.random() < 0.24;
        const r = Math.random();
        const category = r < 0.34 ? 0 : r < 0.63 ? 1 : r < 0.87 ? 2 : r < 0.95 ? 3 : 4;
        return {
          x: randomX ? Math.random() * width : -Math.random() * 60,
          y: 28 + Math.random() * (height - 56),
          vx: 1.15 + Math.random() * 1.1,
          vy: 0,
          isBot,
          category,
          size: isBot ? 5.2 : 4.6,
          seed: Math.random() * 1000,
          eventType: isBot
            ? BOT_EVENTS[Math.floor(Math.random() * BOT_EVENTS.length)]
            : HUMAN_EVENTS[category],
        };
      };

      p.setup = () => {
        const cnv = p.createCanvas(width, height);
        cnv.style('display', 'block');
        p.pixelDensity(Math.min(window.devicePixelRatio || 1, 2));
        for (let i = 0; i < PACKET_COUNT; i++) {
          packets.push(spawnPacket(true));
        }
        if (propsRef.current.reducedMotion) {
          p.noLoop();
        }
      };

      p.draw = () => {
        if (!isVisible && !propsRef.current.reducedMotion) return;

        const { beat: curBeat, botFiltered: curFilter } = propsRef.current;
        p.clear();

        // Crisp subtle technical background grid inside stage
        p.stroke(228, 228, 231, 140);
        p.strokeWeight(1);
        for (let gx = 32; gx < width; gx += 48) {
          p.line(gx, 0, gx, height);
        }

        const gateX = width * 0.48;

        // Beat 1: Flink vertical sieve gate + quarantine channel
        if (curBeat === 1) {
          // Quarantine lane at bottom
          p.noStroke();
          p.fill(255, 219, 206, curFilter ? 75 : 24);
          p.rect(gateX, height - 44, width - gateX, 44);

          // Gate hairline
          p.stroke(curFilter ? '#006e2d' : '#a1a1aa');
          p.strokeWeight(1.5);
          p.drawingContext.setLineDash([4, 4]);
          p.line(gateX, 14, gateX, height - 14);
          p.drawingContext.setLineDash([]);

          // Gate label
          p.noStroke();
          p.fill(curFilter ? '#006e2d' : '#77767b');
          p.textFont('JetBrains Mono, monospace');
          p.textSize(10);
          p.textAlign(p.CENTER, p.TOP);
          p.text(curFilter ? 'FLINK SIEVE · ACTIVE' : 'FLINK SIEVE · BYPASS', gateX, 4);

          if (curFilter) {
            p.fill('#a33600');
            p.textAlign(p.RIGHT, p.BOTTOM);
            p.text('BOT QUARANTINE (13.6%)', width - 10, height - 8);
          }
        }

        // Beat 2: 5 Category horizontal lanes on right side
        if (curBeat === 2) {
          const laneStart = width * 0.46;
          for (let i = 0; i < 5; i++) {
            const ly = 26 + i * ((height - 52) / 4);
            p.stroke(228, 228, 231, 190);
            p.strokeWeight(1);
            p.line(laneStart, ly, width - 56, ly);

            p.noStroke();
            p.fill(CAT_COLORS[i]);
            p.textFont('JetBrains Mono, monospace');
            p.textSize(10);
            p.textAlign(p.RIGHT, p.CENTER);
            p.text(CAT_LABELS[i], width - 10, ly);
          }
        }

        // Update & draw packets + find nearest to pointer for reticle inspection
        let hovered: Packet | null = null;
        let minHoverDist = 28;
        const pointerInside =
          p.mouseX >= 0 && p.mouseX <= width && p.mouseY >= 0 && p.mouseY <= height;

        for (let i = 0; i < packets.length; i++) {
          const pkt = packets[i];
          const n = p.noise(pkt.seed + p.frameCount * 0.008) - 0.5;

          if (!propsRef.current.reducedMotion) {
            pkt.x += pkt.vx;

            if (curBeat === 0) {
              // Beat 0: Organic mixed stream across full stage
              pkt.vy = n * 1.1;
              pkt.y += pkt.vy;
            } else if (curBeat === 1) {
              // Beat 1: Flink sieve splits Bots downward into quarantine lane
              if (pkt.x > gateX - 6) {
                if (pkt.isBot && curFilter) {
                  const targetY = height - 22 + (pkt.seed % 14) - 7;
                  pkt.y += (targetY - pkt.y) * 0.12;
                } else {
                  const targetY = Math.min(height - 62, Math.max(24, pkt.y + n * 1.2));
                  pkt.y += (targetY - pkt.y) * 0.08;
                }
              } else {
                pkt.y += n * 0.9;
              }
            } else {
              // Beat 2: 5-category semantic lanes
              if (pkt.x > width * 0.36) {
                if (pkt.isBot && curFilter) {
                  // Fade/skip bots out gently
                  pkt.y += 1.4;
                } else {
                  const laneY = 26 + pkt.category * ((height - 52) / 4);
                  pkt.y += (laneY - pkt.y) * 0.1;
                }
              } else {
                pkt.y += n * 0.8;
              }
            }

            if (pkt.x > width + 16 || pkt.y > height + 16) {
              packets[i] = spawnPacket(false);
              continue;
            }
            if (pkt.y < 18) pkt.y = 18;
            if (pkt.y > height - 16) pkt.y = height - 16;
          }

          if (pointerInside) {
            const d = p.dist(p.mouseX, p.mouseY, pkt.x, pkt.y);
            if (d < minHoverDist) {
              minHoverDist = d;
              hovered = pkt;
            }
          }

          // Render packet
          p.push();
          p.translate(pkt.x, pkt.y);
          if (pkt.isBot) {
            const quarantined = curBeat >= 1 && curFilter && pkt.x > gateX;
            p.rotate(p.QUARTER_PI);
            p.noFill();
            p.stroke(quarantined ? 'rgba(228, 84, 5, 0.55)' : '#e45405');
            p.strokeWeight(1.4);
            p.rectMode(p.CENTER);
            p.rect(0, 0, pkt.size, pkt.size);
          } else {
            const col = curBeat === 2 && pkt.x > width * 0.42 ? CAT_COLORS[pkt.category] : '#18181b';
            p.noStroke();
            p.fill(col);
            p.rectMode(p.CENTER);
            p.rect(0, 0, pkt.size, pkt.size, 1);
          }
          p.pop();
        }

        // Precision hover reticle
        if (hovered) {
          p.noFill();
          p.stroke(hovered.isBot ? '#e45405' : '#006e2d');
          p.strokeWeight(1);
          p.circle(hovered.x, hovered.y, 18);

          const label = `${hovered.eventType} · ${hovered.isBot ? 'BOT' : 'HUMAN'}`;
          p.textFont('JetBrains Mono, monospace');
          p.textSize(10);
          const tw = p.textWidth(label) + 12;
          const bx = Math.min(width - tw - 6, Math.max(6, hovered.x - tw / 2));
          const by = hovered.y > 38 ? hovered.y - 30 : hovered.y + 14;

          p.fill(255, 255, 255, 240);
          p.stroke('#c8c5cb');
          p.rect(bx, by, tw, 20, 4);
          p.noStroke();
          p.fill(hovered.isBot ? '#a33600' : '#18181b');
          p.textAlign(p.LEFT, p.CENTER);
          p.text(label, bx + 6, by + 10);
        }
      };

      p.windowResized = () => {
        const nextW = host.clientWidth || 520;
        if (Math.abs(nextW - width) > 4) {
          width = nextW;
          p.resizeCanvas(width, height);
        }
      };
    };

    host.innerHTML = '';
    const instance = new p5(sketch, host);

    const ro = new ResizeObserver(() => {
      const nextW = host.clientWidth;
      if (nextW > 40) {
        instance.resizeCanvas(nextW, 220);
      }
    });
    ro.observe(host);

    return () => {
      io.disconnect();
      ro.disconnect();
      instance.remove();
    };
  }, []);

  return (
    <div className="relative w-full">
      <div
        ref={hostRef}
        className="w-full h-[220px] rounded-lg bg-surface-container-low/65 border border-outline-variant/60 overflow-hidden cursor-crosshair"
        aria-label="Flink 实时事件流与 Bot 降噪仿真画布"
      />
      <div className="mt-2 flex items-center justify-between font-label text-[10px] text-on-surface-variant">
        <span className="flex items-center gap-3">
          <span className="inline-flex items-center gap-1.5">
            <span className="w-2 h-2 bg-primary inline-block rounded-[1px]" />
            人类开发者事件
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="w-2 h-2 border border-on-tertiary-container rotate-45 inline-block" />
            Bot / CI 自动化事件
          </span>
        </span>
        <span className="hidden sm:inline">悬停画布可检视单个事件包</span>
      </div>
    </div>
  );
}
