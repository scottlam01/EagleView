// Draws one picture of the sky. The graphics card runs main() once for every pixel. It takes the
// values marked "uniform", which draw-sky.ts sends before each picture, and sets that pixel's color.
precision highp float;
uniform vec2 size;      // canvas size in pixels
uniform float time;     // seconds of movement so far
uniform vec2 look;      // small turn from the slow sway and the mouse
uniform float night;    // 0 is day, 1 is night
uniform vec2 moonAt;    // where the moon sits on screen, clear of the logo
uniform vec2 sunAt;     // where the sun sits on screen, behind the logo
uniform sampler2D grain;

// Smooth 3D noise, read from one small texture so it stays fast
float noise(vec3 x){
  vec3 p=floor(x),f=fract(x);
  f=f*f*(3.-2.*f);
  vec2 uv=mod(p.xy+vec2(37.,239.)*p.z,256.)+f.xy;
  vec2 rg=texture2D(grain,(uv+.5)/256.).xy;
  return mix(rg.x,rg.y,f.z);
}

// How thick the cloud is at a point. Big shapes first, then smaller ones on top.
// Moving the noise upward with time makes the clouds slowly change shape
float cloud(vec3 p,float fine){
  vec3 q=p*vec3(.30,.42,.30)+vec3(0.,-time*.022,0.);
  float f=.54*noise(q); q=q*2.03+vec3(1.7,0.,3.1);
  f+=.27*noise(q); q=q*2.01;
  f+=.13*noise(q);
  if(fine>.0){ q=q*2.02; f+=.06*fine*noise(q); }
  return clamp((f-.50)*3.5-p.y*.95-.06,0.,1.);
}

// The sky's color at a height above the horizon, for day, night or the fade between them
vec3 skyColor(float up){
  vec3 c=mix(vec3(1.),vec3(.87,.945,.985),smoothstep(0.,.10,up));
  c=mix(c,vec3(.67,.845,.915),smoothstep(.06,.26,up));
  c=mix(c,vec3(.43,.73,.81),smoothstep(.22,.62,up));
  vec3 n=mix(vec3(.175,.255,.425),vec3(.105,.18,.325),smoothstep(0.,.20,up));
  return mix(c,mix(n,vec3(.07,.13,.225),smoothstep(.15,.60,up)),night);
}

void main(){
  vec2 uv=(gl_FragCoord.xy-.5*size)/size.y;
  const float horizon=-.055;
  vec2 v=uv-look;
  vec3 dir=normalize(vec3(v.x,v.y-horizon,1.15));
  vec2 from=mix(sunAt,moonAt,night);
  vec3 sun=normalize(vec3(from.x,from.y-horizon,1.15));
  // The light comes in lower than the drawn sun, so the cloud tops glow and the hollows fall into shade
  vec3 light=normalize(vec3(sun.x,.34,1.));
  float below=max(dot(normalize(dir.xz),normalize(sun.xz)),0.);

  // Sky, a wide glow, and the sun itself
  vec3 col=skyColor(dir.y);
  float away=length(v-sunAt);
  col=mix(col,vec3(1.,.995,.97),(.78*exp(-away*away*13.)+.16*exp(-away*2.6))*(1.-night));
  col=mix(col,vec3(1.,.985,.93),smoothstep(.046,.036,away)*.95*(1.-night));

  // At night: a few faint stars, then the moon and its glow
  if(night>0.){
    vec2 cell=floor(v*46.),spot=fract(v*46.)-.5;
    float pick=fract(sin(dot(cell,vec2(41.3,289.1)))*24634.63);
    vec2 off=vec2(fract(pick*57.3),fract(pick*131.7))*.6-.3;
    col+=vec3(.75,.85,1.)*step(.955,pick)*smoothstep(.055,.0,length(spot-off))*(.25+.3*fract(pick*977.))*smoothstep(.08,.3,dir.y)*night;
    // Narrow screens get a smaller moon
    vec2 m=(v-moonAt)/clamp(size.x/size.y*1.4,.62,1.);float far=length(m);
    col+=vec3(.36,.41,.48)*(.34*exp(-far*far*160.)+.26*exp(-far*5.))*night;
    float marks=.6*noise(vec3(m*70.+8.3,2.4))+.4*noise(vec3(m*150.+3.1,5.6));
    vec3 moon=mix(vec3(.86,.89,.93),vec3(.98,.985,1.),smoothstep(.3,.6,marks));
    col=mix(col,moon,smoothstep(.030,.026,far)*night);
  }

  // Walk along the view line through the cloud layer, adding up color until it's solid
  vec3 eye=vec3(0.,2.15,time*.42);
  vec3 haze=mix(vec3(1.,.985,.94),vec3(.185,.255,.405),night);
  float rnd=fract(sin(dot(gl_FragCoord.xy,vec2(12.9898,78.233)))*43758.5453);
  if(dir.y<.02){
    const float top=.95;
    float t=dir.y<-.001?(top-eye.y)/dir.y:60.;
    t*=1.+.03*rnd;
    vec4 sum=vec4(0.);
    for(int i=0;i<72;i++){
      vec3 p=eye+dir*t;
      if(sum.a>.985||t>60.||p.y<-2.2) break;
      float fine=1.-smoothstep(4.,16.,t);
      float d=cloud(p,fine);
      if(d>.01){
        // Less cloud toward the sun means more light here
        float lit=clamp((d-cloud(p+light*.55,0.))*1.5+.16,0.,1.);
        float high=smoothstep(-1.1,.75,p.y);
        float l=clamp(lit*.80+high*.44+.24*pow(below,18.)-.06,0.,1.);
        vec3 c=mix(vec3(.665,.545,.515),vec3(.975,.735,.565),smoothstep(.06,.46,l));
        c=mix(c,mix(vec3(1.,.855,.69),vec3(1.,.935,.79),pow(below,14.)),smoothstep(.38,.78,l));
        // The same light and shade, in moonlight colors
        vec3 dark=mix(vec3(.105,.145,.215),vec3(.235,.285,.375),smoothstep(.06,.46,l));
        dark=mix(dark,mix(vec3(.315,.375,.475),vec3(.365,.43,.535),pow(below,14.)),smoothstep(.38,.85,l));
        c=mix(c,dark,night);
        // Far clouds fade into the white haze at the horizon
        c=mix(c,haze,1.-exp(-.0011*t*t));
        float a=clamp(d*(.26+.045*t),0.,1.);
        sum+=vec4(c*a,a)*(1.-sum.a);
      }
      t+=max(.07,.042*t);
    }
    // Whatever the view line didn't reach is haze
    vec3 rest=mix(mix(vec3(.64,.56,.53),vec3(.12,.16,.235),night),haze,smoothstep(-.34,-.03,dir.y));
    float edge=smoothstep(.012,-.03,dir.y);
    sum.rgb+=rest*(1.-sum.a);
    col=mix(col,sum.rgb,edge);
  }
  // A tiny bit of grain hides color bands
  gl_FragColor=vec4(col+(rnd-.5)/170.,1.);
}
