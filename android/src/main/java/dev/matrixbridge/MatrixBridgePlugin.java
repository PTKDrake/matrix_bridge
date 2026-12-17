package dev.matrixbridge;

import android.content.Context;
import androidx.annotation.NonNull;
import io.flutter.embedding.engine.plugins.FlutterPlugin;
import io.flutter.plugin.common.MethodCall;
import io.flutter.plugin.common.MethodChannel;

/**
 * Loads the native library when Dart asks for it, with `initMatrixBridge()`, and gives it the context it needs to
 * check HTTPS certificates with Android's own trust store. Until then nothing native is loaded, so an app can bundle
 * the library without running it.
 */
public final class MatrixBridgePlugin implements FlutterPlugin, MethodChannel.MethodCallHandler {
    private static boolean loaded;

    private MethodChannel channel;
    private Context context;

    private static native void init(Context context);

    private static synchronized void load(Context context) {
        if (loaded) {
            return;
        }
        System.loadLibrary("matrix_bridge");
        init(context);
        loaded = true;
    }

    @Override
    public void onAttachedToEngine(@NonNull FlutterPluginBinding binding) {
        context = binding.getApplicationContext();
        channel = new MethodChannel(binding.getBinaryMessenger(), "matrix_bridge");
        channel.setMethodCallHandler(this);
    }

    @Override
    public void onDetachedFromEngine(@NonNull FlutterPluginBinding binding) {
        channel.setMethodCallHandler(null);
    }

    @Override
    public void onMethodCall(@NonNull MethodCall call, @NonNull MethodChannel.Result result) {
        if (!call.method.equals("load")) {
            result.notImplemented();
            return;
        }
        try {
            load(context);
            result.success(null);
        } catch (Throwable error) {
            result.error("load_failed", error.toString(), null);
        }
    }
}
