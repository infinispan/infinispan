package org.infinispan.checkstyle.checks;

import com.puppycrawl.tools.checkstyle.api.AbstractCheck;
import com.puppycrawl.tools.checkstyle.api.DetailAST;
import com.puppycrawl.tools.checkstyle.api.FullIdent;
import com.puppycrawl.tools.checkstyle.api.TokenTypes;

public class OneFuzzTestPerFileCheck extends AbstractCheck {

   private static final String SIMPLE_NAME = "FuzzTest";
   private static final String QUALIFIED_NAME = "com.code_intelligence.jazzer.junit.FuzzTest";
   private static final int[] TOKENS = { TokenTypes.ANNOTATION };

   private int fuzzTests;

   @Override
   public int[] getDefaultTokens() {
      return TOKENS;
   }

   @Override
   public int[] getAcceptableTokens() {
      return getDefaultTokens();
   }

   @Override
   public int[] getRequiredTokens() {
      return getDefaultTokens();
   }

   @Override
   public void beginTree(DetailAST rootAST) {
      fuzzTests = 0;
   }

   @Override
   public void visitToken(DetailAST ast) {
      // The name follows the `@`, as an IDENT, or as a DOT tree when the annotation is fully qualified
      String name = FullIdent.createFullIdent(ast.findFirstToken(TokenTypes.AT).getNextSibling()).getText();
      if (!SIMPLE_NAME.equals(name) && !QUALIFIED_NAME.equals(name))
         return;

      fuzzTests++;
      if (fuzzTests > 1) {
         log(ast, "Only one @FuzzTest per file allowed");
      }
   }
}
