import skyShader from './sky.glsl?raw';

// draws at part of the screen's full size, because soft clouds don't need every pixel
const START_SCALE = 0.6;
const LOWEST_SCALE = 0.3;
// a picture that takes longer than this (in milliseconds) counts as slow
const SLOW_FRAME = 40;
const SLOW_FRAMES_BEFORE_SHRINKING = 40;
// how long the change between day and night takes, in milliseconds
const FADE_TIME = 900;
// how far into the movement to start, in seconds, so the first view has good clouds
const START_TIME = 20;
const NOISE_SIZE = 256;
// screens narrower than this (in pixels) get the phone position for the moon
const PHONE_WIDTH = 640;

/** The controls for a running sky. */
export interface SkyControls {
  setNight: (isNight: boolean, isInstant: boolean) => void;
  setPlaying: (isPlaying: boolean) => void;
  stop: () => void;
}

// Makes the random dots the clouds are built from. The same start number gives the same clouds on
// every visit. Green repeats red, moved over, so the shader gets two layers from one read.
function makeNoise(): Uint8Array {
  const red = new Uint8Array(NOISE_SIZE * NOISE_SIZE);
  const dots = new Uint8Array(NOISE_SIZE * NOISE_SIZE * 4);

  // fill red with numbers that look random
  let seed = 7;
  for (let i = 0; i < red.length; i++) {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    red[i] = seed >>> 24;
  }

  // copy red into each dot, and the moved copy into green
  for (let y = 0; y < NOISE_SIZE; y++) {
    for (let x = 0; x < NOISE_SIZE; x++) {
      const place = (y * NOISE_SIZE + x) * 4;
      const movedRow = (y + 239) % NOISE_SIZE;
      const movedColumn = (x + 37) % NOISE_SIZE;
      dots[place] = red[y * NOISE_SIZE + x];
      dots[place + 1] = red[movedRow * NOISE_SIZE + movedColumn];
      dots[place + 3] = 255;
    }
  }
  return dots;
}

// Turns the shader text into a program the graphics card can run, or gives null if it can't
function buildProgram(gl: WebGLRenderingContext): WebGLProgram | null {
  const program = gl.createProgram();
  const parts: Array<[number, string]> = [
    [gl.VERTEX_SHADER, 'attribute vec2 p;void main(){gl_Position=vec4(p,0.,1.);}'],
    [gl.FRAGMENT_SHADER, skyShader],
  ];

  // add the two parts: one places the picture on the screen, and the other colors it in
  for (const [type, code] of parts) {
    const shader = gl.createShader(type);
    if (!shader) {
      return null;
    }
    gl.shaderSource(shader, code);
    gl.compileShader(shader);
    gl.attachShader(program, shader);
  }
  gl.linkProgram(program);

  // say why if it didn't work, so the problem can be found
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) {
    console.error(`The sky could not be drawn: ${gl.getProgramInfoLog(program)}`);
    return null;
  }
  return program;
}

// Takes the drawing context and the sky program, and gives the graphics card the triangle to draw on
// and the noise texture. Returns both, to delete later, and the places where each value goes.
function setUpScene(gl: WebGLRenderingContext, program: WebGLProgram) {
  // cover the screen with one big triangle
  const corners = gl.createBuffer();
  gl.bindBuffer(gl.ARRAY_BUFFER, corners);
  gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 3, -1, -1, 3]), gl.STATIC_DRAW);
  const cornerInput = gl.getAttribLocation(program, 'p');
  gl.enableVertexAttribArray(cornerInput);
  gl.vertexAttribPointer(cornerInput, 2, gl.FLOAT, false, 0, 0);

  // send the random dots, blended smoothly and repeating at the edges
  const noise = gl.createTexture();
  gl.bindTexture(gl.TEXTURE_2D, noise);
  gl.texImage2D(
    gl.TEXTURE_2D, 0, gl.RGBA, NOISE_SIZE, NOISE_SIZE, 0, gl.RGBA, gl.UNSIGNED_BYTE, makeNoise(),
  );
  gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
  gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);

  // the values the shader needs for each picture
  const inputs = {
    size: gl.getUniformLocation(program, 'size'),
    time: gl.getUniformLocation(program, 'time'),
    look: gl.getUniformLocation(program, 'look'),
    sunAt: gl.getUniformLocation(program, 'sunAt'),
    moonAt: gl.getUniformLocation(program, 'moonAt'),
    night: gl.getUniformLocation(program, 'night'),
  };

  return { corners, noise, inputs };
}

/**
 * Takes the canvas to draw on, the logo's element and a function to call if the sky is lost. Draws
 * the moving sky on the canvas and returns the controls, or null when the browser can't draw it, so
 * the page can keep its plain background. It needs the logo's position because the sun sits behind
 * the V, which keeps the V easy to see. The browser can also take the drawing away later, for
 * example when the graphics driver restarts, and onLost is how the page hears about that.
 */
export function startSky(
  canvas: HTMLCanvasElement,
  logo: HTMLElement,
  onLost: () => void,
): SkyControls | null {
  const context = canvas.getContext('webgl', {
    antialias: false,
    alpha: false,
    powerPreference: 'low-power',
  });
  if (!context) {
    return null;
  }
  // named again here, so the functions below know it's never empty
  const gl: WebGLRenderingContext = context;
  const program = buildProgram(gl);
  if (!program) {
    return null;
  }
  gl.useProgram(program);

  // hand over the shape and the noise, and find where the changing values go
  const { corners, noise, inputs } = setUpScene(gl, program);

  let scale = START_SCALE;
  let time = START_TIME;
  let lastFrameTime = 0;
  let frameRequest = 0;
  let slowFrames = 0;
  let isPlaying = false;
  // turns true once the sky is shut down, so the controls stop doing anything
  let isStopped = false;
  // 0 is day and 1 is night. nightGoal is where the fade is heading
  let night = 0;
  let nightGoal = 0;
  // how far the view is turned, and how far the mouse asks it to turn
  const turn = { x: 0, y: 0 };
  const mouse = { x: 0, y: 0 };

  // matches the picture's size to the window
  function fitWindow() {
    canvas.width = Math.max(2, Math.round(window.innerWidth * scale));
    canvas.height = Math.max(2, Math.round(window.innerHeight * scale));
    gl.viewport(0, 0, canvas.width, canvas.height);
  }

  // sends the current values and draws one picture
  function draw() {
    const width = window.innerWidth;
    const height = window.innerHeight;
    const box = logo.getBoundingClientRect();
    // add the scroll back, so the sun stays put when the page scrolls
    const logoTop = box.top + window.scrollY;

    // put the sun behind the V, which is just right of the logo's middle
    const sunX = box.left + box.width * 0.523;
    const sunY = logoTop + box.height * 0.52;

    // put the moon up and to the left. On a phone it fits between the menu and the logo
    const isPhone = width < PHONE_WIDTH;
    const moonX = width * (isPhone ? 0.15 : 0.14);
    const moonY = isPhone ? logoTop - 34 : height * 0.2;

    gl.uniform2f(inputs.size, canvas.width, canvas.height);
    gl.uniform1f(inputs.time, time);
    // sway a little from side to side, on top of the turn toward the mouse
    gl.uniform2f(inputs.look, turn.x + Math.sin(time * 0.05) * 0.012, turn.y);
    gl.uniform2f(inputs.sunAt, (sunX - width / 2) / height, 0.5 - sunY / height);
    gl.uniform2f(inputs.moonAt, (moonX - width / 2) / height, 0.5 - moonY / height);
    // ease the fade in and out
    gl.uniform1f(inputs.night, night * night * (3 - 2 * night));
    gl.drawArrays(gl.TRIANGLES, 0, 3);
  }

  // moves everything on a little, draws it, and asks for the next picture
  function drawNextFrame(now: number) {
    frameRequest = 0;
    const isFading = night !== nightGoal;
    // rest when nothing is moving or the tab is hidden, to save power
    if ((!isPlaying && !isFading) || document.hidden) {
      return;
    }

    // cap the step, so the clouds don't jump after a pause
    const gap = lastFrameTime ? now - lastFrameTime : 16;
    const step = Math.min(gap, 100);
    lastFrameTime = now;

    if (isPlaying) {
      time += step / 1000;
      // turn gently toward the mouse
      const pull = Math.min(1, step * 0.002);
      turn.x += (mouse.x - turn.x) * pull;
      turn.y += (mouse.y - turn.y) * pull;
    }

    // fade toward day or night, even while the clouds are paused
    const fadeStep = step / FADE_TIME;
    night += Math.max(-fadeStep, Math.min(fadeStep, nightGoal - night));

    // draw fewer pixels when this computer can't keep up
    slowFrames = gap > SLOW_FRAME ? slowFrames + 1 : Math.max(0, slowFrames - 0.5);
    if (slowFrames > SLOW_FRAMES_BEFORE_SHRINKING && scale > LOWEST_SCALE) {
      scale -= 0.1;
      slowFrames = 0;
      fitWindow();
    }

    draw();
    frameRequest = requestAnimationFrame(drawNextFrame);
  }

  // starts the pictures again if they aren't already running
  function wake() {
    if (!frameRequest) {
      lastFrameTime = 0;
      frameRequest = requestAnimationFrame(drawNextFrame);
    }
  }

  // redraws right away when the window changes size, even while paused
  function handleResize() {
    fitWindow();
    draw();
  }

  // touch screens are left out, because a tap would make the view jump
  function handlePointerMove(event: PointerEvent) {
    if (event.pointerType === 'mouse') {
      mouse.x = -(event.clientX / window.innerWidth - 0.5) * 0.035;
      mouse.y = (event.clientY / window.innerHeight - 0.5) * 0.02;
    }
  }

  // ends the drawing and stops listening to the page
  function shutDown() {
    isStopped = true;
    cancelAnimationFrame(frameRequest);
    window.removeEventListener('resize', handleResize);
    window.removeEventListener('pointermove', handlePointerMove);
    document.removeEventListener('visibilitychange', wake);
    canvas.removeEventListener('webglcontextlost', handleContextLost);
  }

  // the browser took the drawing away, so give up on this sky and tell the page
  function handleContextLost() {
    shutDown();
    onLost();
  }

  // follow the window, the mouse, the tab and the loss of the drawing, then show the first picture
  canvas.addEventListener('webglcontextlost', handleContextLost);
  window.addEventListener('resize', handleResize);
  window.addEventListener('pointermove', handlePointerMove);
  document.addEventListener('visibilitychange', wake);
  fitWindow();
  draw();

  return {
    // switch to day or night, right away or as a fade
    setNight: (isNight, isInstant) => {
      if (isStopped) {
        return;
      }
      nightGoal = isNight ? 1 : 0;
      if (isInstant) {
        night = nightGoal;
      }
      draw();
      wake();
    },
    // move or pause the clouds
    setPlaying: (shouldPlay) => {
      if (isStopped) {
        return;
      }
      isPlaying = shouldPlay;
      wake();
    },
    // clean up when the visitor leaves the page
    stop: () => {
      shutDown();
      gl.deleteTexture(noise);
      gl.deleteBuffer(corners);
      gl.deleteProgram(program);
    },
  };
}
