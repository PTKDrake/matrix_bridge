package dev.matrixbridge;

import android.content.Context;
import androidx.annotation.NonNull;
import io.flutter.embedding.engine.plugins.FlutterPlugin;

/** Gives the native library the context it needs to check HTTPS certificates with Android's own trust store. */
public final class MatrixBridgePlugin implements FlutterPlugin {
    static {
        System.loadLibrary("matrix_bridge");
    }

    private static native void init(Context context);

    @Override
    public void onAttachedToEngine(@NonNull FlutterPluginBinding binding) {
        init(binding.getApplicationContext());
    }

    @Override
    public void onDetachedFromEngine(@NonNull FlutterPluginBinding binding) {}
}
