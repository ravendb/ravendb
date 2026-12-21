import "./IconAscii.scss";
import { useEffect, useRef } from "react";
import { useThemeColors } from "./useThemeColors";
import { useParticles } from "./useParticles";
import { lerpColor } from "./helpers";
import { settings, shapeTemplate } from "./config";
import { chatbotActions, chatbotSelectors } from "components/shell/chatbot/store/chatbotSlice";
import { useAppDispatch, useAppSelector } from "components/store";

const WAVE_FRAME_INTERVAL_MS = 1000 / 20;
const MOUSE_OUTSIDE_CANVAS = { x: -1000, y: -1000 };

export default function AsciiLogo() {
    const dispatch = useAppDispatch();
    const isAnimationFinished = useAppSelector(chatbotSelectors.isAsciiAnimationFinished);

    const wrapperRef = useRef<HTMLDivElement | null>(null);
    const canvasRef = useRef<HTMLCanvasElement | null>(null);
    const particles = useParticles(shapeTemplate, settings);
    const { activeColor, baseColor } = useThemeColors();

    useEffect(() => {
        const wrapper = wrapperRef.current;
        const canvas = canvasRef.current;
        if (!wrapper || !canvas) {
            return;
        }

        const ctx = canvas.getContext("2d");
        if (!ctx) {
            return;
        }
        const dpr = window.devicePixelRatio || 1;

        canvas.width = settings.boxSize * dpr;
        canvas.height = settings.boxSize * dpr;
        canvas.style.width = `${settings.boxSize}px`;
        canvas.style.height = `${settings.boxSize}px`;
        ctx.scale(dpr, dpr);
        ctx.font = settings.font;
        ctx.textBaseline = "top";

        let frameRequestId = 0;
        let waveTimeoutId = 0;
        let isVisible = false;
        let frameCount = 0;
        let mouseClientPosition: { x: number; y: number } | null = null;
        const scanEndIndex = particles.length + settings.scanTailPadding;
        let currentScanIndex = isAnimationFinished ? scanEndIndex : 0;
        const hoverRadiusSq = settings.hoverRadius * settings.hoverRadius;
        let introFinished = isAnimationFinished;

        const drawFrame = (timestamp: number) => {
            ctx.clearRect(0, 0, settings.boxSize, settings.boxSize);
            const wavePhase = timestamp * settings.gradientSpeedPerMs;
            const mouse = getMousePositionOnCanvas();

            const isScanning = !introFinished && frameCount > settings.startDelay;
            if (isScanning && currentScanIndex < scanEndIndex) {
                currentScanIndex += settings.charsPerFrame;
            }

            let hasActiveTimers = false;

            particles.forEach((p, index) => {
                const dx = mouse.x - p.centerX;
                const dy = mouse.y - p.centerY;
                const distSq = dx * dx + dy * dy;
                const isHovered = distSq < hoverRadiusSq;
                const isBeingScanned =
                    isScanning && index >= currentScanIndex && index < currentScanIndex + settings.charsPerFrame;

                if (isHovered || isBeingScanned) {
                    p.timer = settings.randomDuration;
                }

                if (p.timer > 0) {
                    p.timer--;
                    hasActiveTimers = true;
                    if (frameCount % settings.flickerSpeed === 0) {
                        p.current = settings.possibleChars.charAt(
                            Math.floor(Math.random() * settings.possibleChars.length)
                        );
                    }
                    ctx.fillStyle = activeColor.current;
                } else {
                    p.current = p.original;

                    if (index < currentScanIndex) {
                        const diagonalPos = p.x + p.y;
                        const wave = Math.sin(diagonalPos * settings.gradientScale - wavePhase);
                        const factor = (wave + 1) / 2;
                        ctx.fillStyle = lerpColor(settings.color1, settings.color2, factor);
                    } else {
                        ctx.fillStyle = baseColor.current;
                    }
                }

                ctx.fillText(p.current, p.x, p.y);
            });

            const isScanFinished = currentScanIndex >= scanEndIndex;
            if (!introFinished && isScanFinished && !hasActiveTimers) {
                introFinished = true;
                dispatch(chatbotActions.asciiAnimationFinished());
            }

            frameCount++;
            return hasActiveTimers;
        };

        const getMousePositionOnCanvas = () => {
            if (!mouseClientPosition) {
                return MOUSE_OUTSIDE_CANVAS;
            }
            const rect = canvas.getBoundingClientRect();
            return { x: mouseClientPosition.x - rect.left, y: mouseClientPosition.y - rect.top };
        };

        const stopFrames = () => {
            window.clearTimeout(waveTimeoutId);
            cancelAnimationFrame(frameRequestId);
            frameRequestId = 0;
        };

        const requestFrame = () => {
            window.clearTimeout(waveTimeoutId);
            if (isVisible && !frameRequestId) {
                frameRequestId = requestAnimationFrame(render);
            }
        };

        const render = (timestamp: number) => {
            frameRequestId = 0;
            const hasActiveTimers = drawFrame(timestamp);

            if (introFinished && !hasActiveTimers) {
                waveTimeoutId = window.setTimeout(requestFrame, WAVE_FRAME_INTERVAL_MS);
            } else {
                requestFrame();
            }
        };

        const handleMouseMove = (event: MouseEvent) => {
            mouseClientPosition = { x: event.clientX, y: event.clientY };
            requestFrame();
        };

        const handleMouseLeave = () => {
            mouseClientPosition = null;
        };

        const visibilityObserver = new IntersectionObserver((entries) => {
            isVisible = entries[entries.length - 1].isIntersecting;
            if (isVisible) {
                requestFrame();
            } else {
                stopFrames();
            }
        });

        drawFrame(performance.now());
        visibilityObserver.observe(canvas);
        wrapper.addEventListener("mousemove", handleMouseMove);
        wrapper.addEventListener("mouseleave", handleMouseLeave);

        return () => {
            stopFrames();
            visibilityObserver.disconnect();
            wrapper.removeEventListener("mousemove", handleMouseMove);
            wrapper.removeEventListener("mouseleave", handleMouseLeave);
        };
    }, [activeColor, baseColor, isAnimationFinished]);

    return (
        <div ref={wrapperRef} className="ascii-wrapper">
            <canvas ref={canvasRef} />
        </div>
    );
}
