import { useEffect, useRef, useState } from 'react';
import * as THREE from 'three';
import type { ScrollNarrativeState } from '../hooks/useScrollNarrative';

interface AmbientThreeCanvasProps {
  scrollRef: React.MutableRefObject<ScrollNarrativeState>;
  botFiltered: boolean;
}

export function AmbientThreeCanvas({ scrollRef, botFiltered }: AmbientThreeCanvasProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const botFilteredRef = useRef(botFiltered);
  const [webglFailed, setWebglFailed] = useState(false);

  useEffect(() => {
    botFilteredRef.current = botFiltered;
  }, [botFiltered]);

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    let renderer: THREE.WebGLRenderer;
    try {
      renderer = new THREE.WebGLRenderer({
        antialias: true,
        alpha: true,
        powerPreference: 'high-performance',
      });
    } catch {
      setWebglFailed(true);
      return;
    }

    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    renderer.setPixelRatio(dpr);
    renderer.setSize(window.innerWidth, window.innerHeight);
    renderer.setClearColor(0x000000, 0);
    container.innerHTML = '';
    container.appendChild(renderer.domElement);

    const scene = new THREE.Scene();
    const camera = new THREE.PerspectiveCamera(42, window.innerWidth / window.innerHeight, 0.1, 120);
    camera.position.set(0, 7.5, 16.5);
    camera.lookAt(0, 0, 0);

    // 1. Deformable Topographic Wireframe Grid
    const segX = 64;
    const segY = 38;
    const planeGeo = new THREE.PlaneGeometry(34, 22, segX, segY);
    planeGeo.rotateX(-Math.PI / 2);

    const basePositions = new Float32Array(planeGeo.attributes.position.array);
    const wireMat = new THREE.MeshBasicMaterial({
      color: 0xa1a1aa,
      wireframe: true,
      transparent: true,
      opacity: 0.24,
    });
    const terrainMesh = new THREE.Mesh(planeGeo, wireMat);
    terrainMesh.position.set(0, -2.4, -2);
    scene.add(terrainMesh);

    // 2. Floating Telemetry Constellation Nodes (ink, green, orange)
    const nodeCount = 110;
    const nodePositions = new Float32Array(nodeCount * 3);
    const nodeColors = new Float32Array(nodeCount * 3);
    const nodeSeeds = new Float32Array(nodeCount * 3);

    const colInk = new THREE.Color('#18181b');
    const colGreen = new THREE.Color('#006e2d');
    const colOrange = new THREE.Color('#e45405');

    for (let i = 0; i < nodeCount; i++) {
      const i3 = i * 3;
      const rx = (Math.random() - 0.5) * 30;
      const ry = (Math.random() - 0.5) * 6 + 0.5;
      const rz = (Math.random() - 0.5) * 18 - 2;
      nodePositions[i3] = rx;
      nodePositions[i3 + 1] = ry;
      nodePositions[i3 + 2] = rz;

      nodeSeeds[i3] = rx;
      nodeSeeds[i3 + 1] = Math.random() * Math.PI * 2;
      nodeSeeds[i3 + 2] = 0.4 + Math.random() * 0.9;

      const pick = i % 10;
      const c = pick === 0 ? colOrange : pick <= 2 ? colGreen : colInk;
      nodeColors[i3] = c.r;
      nodeColors[i3 + 1] = c.g;
      nodeColors[i3 + 2] = c.b;
    }

    const nodeGeo = new THREE.BufferGeometry();
    nodeGeo.setAttribute('position', new THREE.BufferAttribute(nodePositions, 3));
    nodeGeo.setAttribute('color', new THREE.BufferAttribute(nodeColors, 3));

    const nodeMat = new THREE.PointsMaterial({
      size: 0.14,
      vertexColors: true,
      transparent: true,
      opacity: 0.58,
      sizeAttenuation: true,
    });
    const nodePoints = new THREE.Points(nodeGeo, nodeMat);
    scene.add(nodePoints);

    // Subtle mouse parallax
    const mouseTarget = { x: 0, y: 0 };
    const mouseCurrent = { x: 0, y: 0 };
    const onPointerMove = (e: PointerEvent) => {
      mouseTarget.x = (e.clientX / window.innerWidth - 0.5) * 2;
      mouseTarget.y = (e.clientY / window.innerHeight - 0.5) * 2;
    };
    window.addEventListener('pointermove', onPointerMove, { passive: true });

    const onResize = () => {
      const w = window.innerWidth;
      const h = window.innerHeight;
      camera.aspect = w / h;
      camera.updateProjectionMatrix();
      renderer.setSize(w, h);
    };
    window.addEventListener('resize', onResize, { passive: true });

    let rafId = 0;
    let time = 0;
    let isHidden = document.hidden;

    const onVisibilityChange = () => {
      isHidden = document.hidden;
    };
    document.addEventListener('visibilitychange', onVisibilityChange);

    // Chapter camera choreography targets
    const chapterTargets = [
      { y: 7.4, z: 16.5, rotZ: 0.0, opacity: 0.24 }, // Ch 00: Broad horizon
      { y: 9.2, z: 14.8, rotZ: 0.03, opacity: 0.2 }, // Ch 01: Ordered leaderboard grid
      { y: 8.0, z: 15.6, rotZ: -0.04, opacity: 0.22 }, // Ch 02: Dual stream signal/noise
      { y: 6.8, z: 14.2, rotZ: 0.02, opacity: 0.19 }, // Ch 03: Ecosystem constellation
      { y: 6.2, z: 15.2, rotZ: -0.02, opacity: 0.27 }, // Ch 04: Rising momentum ridge
    ];

    const renderFrame = (dt: number) => {
      const scroll = scrollRef.current;
      const ch = Math.min(4, Math.max(0, scroll.activeChapter));
      const target = chapterTargets[ch];

      time += dt;
      mouseCurrent.x += (mouseTarget.x - mouseCurrent.x) * 0.05;
      mouseCurrent.y += (mouseTarget.y - mouseCurrent.y) * 0.05;

      // Smooth camera transition
      camera.position.x += (mouseCurrent.x * 1.15 - camera.position.x) * 0.05;
      camera.position.y += (target.y - mouseCurrent.y * 0.65 - camera.position.y) * 0.04;
      camera.position.z += (target.z - camera.position.z) * 0.04;
      camera.lookAt(0, -1.0, -2.5);

      wireMat.opacity += (target.opacity - wireMat.opacity) * 0.04;
      terrainMesh.rotation.z += (target.rotZ - terrainMesh.rotation.z) * 0.04;

      // Update topographic wave vertices
      const posAttr = planeGeo.attributes.position as THREE.BufferAttribute;
      const arr = posAttr.array as Float32Array;
      const isMomentum = ch === 4;
      const isSignal = ch === 2;
      const botMode = botFilteredRef.current ? 1.0 : 1.35;

      for (let i = 0; i < arr.length; i += 3) {
        const bx = basePositions[i];
        const bz = basePositions[i + 2];

        let h =
          Math.sin(bx * 0.28 + time * 0.75) * 0.55 +
          Math.cos(bz * 0.34 - time * 0.55) * 0.42 +
          Math.sin((bx + bz) * 0.16 + time * 0.4) * 0.3;

        if (isSignal) {
          // Subtle dual-channel trough in Chapter 02
          const lane = Math.abs(bz) < 2.2 ? -0.45 : 0.25;
          h = h * 0.75 * botMode + lane;
        } else if (isMomentum) {
          // Ascending ridge from left to right in Chapter 04
          const ramp = ((bx + 17) / 34) * 1.85;
          h = h * 0.6 + ramp - 0.7;
        } else {
          h *= botMode;
        }

        arr[i + 1] = h;
      }
      posAttr.needsUpdate = true;

      // Drift constellation nodes
      const nAttr = nodeGeo.attributes.position as THREE.BufferAttribute;
      const nArr = nAttr.array as Float32Array;
      for (let i = 0; i < nodeCount; i++) {
        const i3 = i * 3;
        const phase = nodeSeeds[i3 + 1];
        const speed = nodeSeeds[i3 + 2];
        nArr[i3 + 1] = Math.sin(time * speed + phase) * 1.1 + (ch === 4 ? ((nArr[i3] + 15) / 30) * 1.4 : 0.4);
      }
      nAttr.needsUpdate = true;

      renderer.render(scene, camera);
    };

    if (scrollRef.current.reducedMotion) {
      renderFrame(0.016);
    } else {
      let last = performance.now();
      const loop = (now: number) => {
        rafId = window.requestAnimationFrame(loop);
        if (isHidden) {
          last = now;
          return;
        }
        const dt = Math.min(0.05, (now - last) / 1000);
        last = now;
        renderFrame(dt);
      };
      rafId = window.requestAnimationFrame(loop);
    }

    return () => {
      if (rafId) window.cancelAnimationFrame(rafId);
      window.removeEventListener('pointermove', onPointerMove);
      window.removeEventListener('resize', onResize);
      document.removeEventListener('visibilitychange', onVisibilityChange);
      planeGeo.dispose();
      wireMat.dispose();
      nodeGeo.dispose();
      nodeMat.dispose();
      renderer.dispose();
      if (renderer.domElement.parentNode === container) {
        container.removeChild(renderer.domElement);
      }
    };
  }, [scrollRef]);

  return (
    <div
      aria-hidden="true"
      className="pointer-events-none fixed inset-0 z-0 overflow-hidden swiss-blueprint-grid"
    >
      {!webglFailed && <div ref={containerRef} className="h-full w-full" />}
      {/* Subtle architectural edge vignette so center content stays crisp */}
      <div
        className="pointer-events-none absolute inset-0"
        style={{
          background:
            'radial-gradient(ellipse 85% 70% at 50% 35%, rgba(249,249,250,0.42) 0%, rgba(249,249,250,0.78) 100%)',
        }}
      />
    </div>
  );
}
